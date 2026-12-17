//! Periodic BEP 33 measurements and storage cleanup.

use std::sync::Arc;
use std::time::Duration;

use dc4_dht::{Dht, ScrapeReport};
use dc4_store::ScrapeItem;
use futures::stream::{FuturesUnordered, StreamExt};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use crate::config::CrawlConfig;
use crate::stores::CrawlStore;

/// Shortest pause of an idle scrape worker.
pub const SCRAPE_IDLE_MIN: Duration = Duration::from_secs(60);
/// Longest pause of an idle scrape worker.
pub const SCRAPE_IDLE_MAX: Duration = Duration::from_secs(600);
/// Cap of `removed_keys` rows (bep33.md §4a: ~1M LRU).
pub const SCRAPE_REMOVED_KEYS_CAP: i64 = dc4_store::MAX_REMOVED_KEYS;
/// Most tombstones one sweep deletes (bounds one sweep's write load; the
/// rest go on the next sweep, biggest first).
pub const MAX_PURGE_BATCH: i64 = 10_000;

const METRIC_SCRAPES: &str = "dc4_scrape_total";
const METRIC_PURGED: &str = "dc4_purge_tombstoned_total";
const METRIC_PURGED_GAVE_UP: &str = "dc4_purge_gave_up_total";
const METRIC_DUE_DEPTH: &str = "dc4_scrape_due_depth";
const METRIC_REMOVED_KEYS: &str = "dc4_removed_keys_count";
const METRIC_ZERO_SEEDER_SHARE: &str = "dc4_scrape_zero_seeder_share";
const METRIC_UNAWARE_SHARE: &str = "dc4_scrape_unaware_share";

/// Everything the scrape worker needs from `[crawl]`.
#[derive(Debug, Clone)]
pub struct ScrapeTuning {
    /// Rows claimed per round (`scrape_batch`).
    pub batch: i64,
    /// Consecutive dead scrapes before a tombstone (`max_scrape_failures`).
    pub max_failures: u32,
    /// A swarm is dead when its estimate is at most this
    /// (`scrape_seeder_threshold`).
    pub threshold: u64,
    /// Overall deadline of one scrape lookup (`scrape_lookup_timeout_secs`).
    pub lookup_timeout: Duration,
    /// In-flight scrape lookups per worker (`scrape_concurrency`).
    pub concurrency: usize,
    /// Re-scrape interval of rows with an estimate (`scrape_interval_secs`).
    pub live_interval: Duration,
    /// Re-scrape interval of rows without one (`scrape_unknown_interval_secs`).
    pub unknown_interval: Duration,
    /// Interval of the purge sweep (`scrape_sweep_secs`).
    pub sweep_interval: Duration,
    /// Grace before a tombstoned row is hard-purged (`tombstone_purge_hours`).
    pub purge_grace: Duration,
    /// Age before a gave-up queue row is hard-purged (`gave_up_purge_hours`).
    /// Gave-up rows count against the admission cap without ever becoming
    /// claimable again, so without this sweep the queue fills with corpses
    /// and the crawler stalls.
    pub gave_up_purge: Duration,
}

impl ScrapeTuning {
    /// Timings from `[crawl]`. The worker count lives in
    /// [`crate::crawl::Crawler::start`], which spawns the workers.
    pub fn from_config(c: &CrawlConfig) -> Self {
        Self {
            batch: i64::try_from(c.scrape_batch).unwrap_or(i64::MAX),
            max_failures: c.max_scrape_failures,
            threshold: u64::from(c.scrape_seeder_threshold),
            lookup_timeout: Duration::from_secs(c.scrape_lookup_timeout_secs),
            concurrency: c.scrape_concurrency,
            live_interval: Duration::from_secs(c.scrape_interval_secs),
            unknown_interval: Duration::from_secs(c.scrape_unknown_interval_secs),
            sweep_interval: Duration::from_secs(c.scrape_sweep_secs),
            purge_grace: Duration::from_secs(c.tombstone_purge_hours.saturating_mul(3600)),
            gave_up_purge: Duration::from_secs(c.gave_up_purge_hours.saturating_mul(3600)),
        }
    }
}

impl Default for ScrapeTuning {
    /// The spec defaults (a default `[crawl]` section).
    fn default() -> Self {
        Self::from_config(&CrawlConfig::default())
    }
}

/// The classification of one scrape report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScrapeVerdict {
    /// An aware estimate above the threshold; carries the estimate.
    Live { est: u32 },
    /// An aware estimate at or below the threshold over every available
    /// family; carries the estimate.
    Dead { est: u32 },
    /// No aware responses, a saturated union, or a single-family zero while
    /// the other family is still available: keep the old estimate, change
    /// nothing.
    Unknown,
}

/// Classifies `report` against `threshold`. Death needs every available
/// family attempted: `families_attempted >= 2` on dual-stack, or a single
/// family when `v6_available` is false (no v6 sockets, so the v6 pass could
/// never run). A deadline-skipped v6 pass on a v6-capable host stays
/// unknown, never dead.
pub fn classify(report: &ScrapeReport, threshold: u64, v6_available: bool) -> ScrapeVerdict {
    let Some(est) = report.seeders_est() else {
        return ScrapeVerdict::Unknown;
    };
    if est > threshold {
        return ScrapeVerdict::Live {
            est: u32::try_from(est).unwrap_or(u32::MAX),
        };
    }
    if report.families_attempted >= 2 || (!v6_available && report.families_attempted >= 1) {
        return ScrapeVerdict::Dead {
            est: u32::try_from(est).unwrap_or(u32::MAX),
        };
    }
    ScrapeVerdict::Unknown
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RetentionVerdict {
    Positive(i32),
    Peer,
    Zero,
    Unknown,
}

impl RetentionVerdict {
    pub(crate) fn fields(self) -> (bool, i64, Option<i32>) {
        match self {
            Self::Positive(estimate) => (false, 7 * 86400, Some(estimate)),
            Self::Peer => (false, 86400, None),
            Self::Unknown => (false, 0, None),
            Self::Zero => (true, 0, Some(0)),
        }
    }
}

fn strict_verdict(
    report: &ScrapeReport,
    require_v4: bool,
    require_v6: bool,
    timed_out: bool,
) -> RetentionVerdict {
    if report.seed_filters.iter().flatten().any(|&byte| byte != 0) {
        let estimate = report.seeders_est().and_then(|n| i32::try_from(n).ok());
        return estimate.map_or(RetentionVerdict::Peer, |n| {
            RetentionVerdict::Positive(n.max(1))
        });
    }
    if !report.peers.is_empty() {
        return RetentionVerdict::Peer;
    }
    let v4 = report
        .empty_prefixes
        .iter()
        .filter(|ip| ip.is_ipv4())
        .count();
    let v6 = report
        .empty_prefixes
        .iter()
        .filter(|ip| ip.is_ipv6())
        .count();
    if !timed_out
        && (!require_v4 || v4 >= 3)
        && (!require_v6 || v6 >= 3)
        && (require_v4 || require_v6)
    {
        RetentionVerdict::Zero
    } else {
        RetentionVerdict::Unknown
    }
}

/// One gave-up purge: removes queue rows that gave up more than `older_than`
/// ago and returns the rows removed. Split out for tests (a [`Scraper`]
/// needs a DHT node, which unit tests do not start); [`Scraper::sweep`]
/// only moves the count into metrics and logs.
async fn sweep_gave_up<S: CrawlStore>(store: &S, older_than: Duration) -> dc4_store::Result<u64> {
    store.purge_gave_up(older_than).await
}

/// One scrape worker: claims due rows, scrapes them, writes the outcomes,
/// and sweeps tombstones and gave-up queue rows on `sweep_interval`.
#[derive(Debug)]
pub struct Scraper<S> {
    store: S,
    dht: Dht,
    tuning: ScrapeTuning,
    require_v4: bool,
    require_v6: bool,
}

impl<S: CrawlStore> Scraper<S> {
    /// A worker around `store` and the DHT node.
    pub fn new(store: S, dht: Dht, tuning: ScrapeTuning) -> Self {
        let require_v6 = dht.has_v6();
        Self {
            store,
            dht,
            tuning,
            require_v4: true,
            require_v6,
        }
    }

    pub(crate) fn required_families(mut self, v4: bool, v6: bool) -> Self {
        self.require_v4 = v4;
        self.require_v6 = v6;
        self
    }

    pub(crate) async fn probe(&self, keys: &[dc4_core::DhtKey]) -> RetentionVerdict {
        self.probe_with_timeout(keys, self.tuning.lookup_timeout, false)
            .await
    }

    pub(crate) async fn probe_with_timeout(
        &self,
        keys: &[dc4_core::DhtKey],
        timeout: Duration,
        final_check: bool,
    ) -> RetentionVerdict {
        let mut reports: FuturesUnordered<_> = keys
            .iter()
            .map(|key| async move {
                let start = tokio::time::Instant::now();
                let report = if final_check {
                    self.dht.confirm_scrape(*key, timeout).await
                } else {
                    self.dht.scrape(*key, timeout).await
                };
                strict_verdict(
                    &report,
                    self.require_v4,
                    self.require_v6,
                    start.elapsed() >= timeout,
                )
            })
            .collect();
        let mut verdict = RetentionVerdict::Zero;
        while let Some(result) = reports.next().await {
            match result {
                RetentionVerdict::Positive(_) => return result,
                RetentionVerdict::Peer => verdict = RetentionVerdict::Peer,
                RetentionVerdict::Unknown if verdict == RetentionVerdict::Zero => {
                    verdict = RetentionVerdict::Unknown
                }
                _ => {}
            }
        }
        verdict
    }

    pub(crate) async fn maintenance(
        &self,
        stop: CancellationToken,
        paused: Arc<std::sync::atomic::AtomicBool>,
    ) {
        let mut interval = tokio::time::interval(self.tuning.sweep_interval);
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                _ = interval.tick() => {
                    if !paused.load(std::sync::atomic::Ordering::Relaxed) {
                        self.sweep().await;
                    }
                }
            }
        }
    }

    /// Runs until `stop` is cancelled. Store errors are logged, never fatal:
    /// the next round retries.
    pub async fn run(self: Arc<Self>, stop: CancellationToken) {
        if let Some(store) = self.store.retention_store() {
            self.run_retention(store, stop).await;
            return;
        }
        let mut idle = SCRAPE_IDLE_MIN;
        loop {
            if stop.is_cancelled() {
                return;
            }
            let items = match self
                .store
                .claim_scrape_due(
                    self.tuning
                        .batch
                        .min(i64::try_from(self.tuning.concurrency).unwrap_or(i64::MAX)),
                    self.tuning.live_interval,
                    self.tuning.unknown_interval,
                )
                .await
            {
                Ok(items) => items,
                Err(e) => {
                    tracing::error!(error = %e, "scrape claim failed");
                    idle = self.sleep(idle, &stop).await;
                    continue;
                }
            };
            // The last claim size, saturating at the batch: nonzero means
            // backlog, zero means the worker is idle.
            metrics::gauge!(METRIC_DUE_DEPTH).set(items.len() as f64);
            if items.is_empty() {
                idle = self.sleep(idle, &stop).await;
                continue;
            }
            idle = SCRAPE_IDLE_MIN;
            self.scrape_all(&items, &stop).await;
        }
    }

    async fn run_retention(&self, store: &dc4_store::Store, stop: CancellationToken) {
        let mut idle = SCRAPE_IDLE_MIN;
        let capacity = self
            .tuning
            .batch
            .min(i64::try_from(self.tuning.concurrency).unwrap_or(i64::MAX));
        let lease = self.tuning.lookup_timeout.as_secs().saturating_add(30);
        loop {
            let claims = tokio::select! {
                () = stop.cancelled() => return,
                result = store.claim_retention(capacity, lease) => result,
            };
            let claims = match claims {
                Ok(claims) if !claims.is_empty() => claims,
                Ok(_) => {
                    idle = self.sleep(idle, &stop).await;
                    continue;
                }
                Err(error) => {
                    tracing::warn!(%error, "claiming liveness work failed");
                    idle = self.sleep(idle, &stop).await;
                    continue;
                }
            };
            idle = SCRAPE_IDLE_MIN;
            let mut probes: FuturesUnordered<_> = claims
                .into_iter()
                .map(|(item, target)| async move { (item, self.probe(&target.keys).await) })
                .collect();
            loop {
                let result = tokio::select! {
                    () = stop.cancelled() => return,
                    next = probes.next() => next,
                };
                let Some((item, verdict)) = result else { break };
                let (zero, hold, estimate) = verdict.fields();
                let outcome = match verdict {
                    RetentionVerdict::Zero => "zero",
                    RetentionVerdict::Unknown => "unknown",
                    RetentionVerdict::Peer => "peer",
                    RetentionVerdict::Positive(_) => "positive",
                };
                metrics::counter!(METRIC_SCRAPES, "outcome" => outcome).increment(1);
                let next_probe = match verdict {
                    RetentionVerdict::Zero => Duration::from_secs(12 * 3600),
                    RetentionVerdict::Unknown => self.tuning.unknown_interval,
                    RetentionVerdict::Peer => Duration::from_secs(24 * 3600),
                    RetentionVerdict::Positive(_) => self.tuning.live_interval,
                };
                if let Err(error) = store
                    .record_retention(&item, zero, hold, estimate, next_probe)
                    .await
                {
                    tracing::warn!(%error, "recording liveness failed");
                }
            }
        }
    }

    /// Scrapes every claimed item with bounded concurrency, writes
    /// tombstones per row (conditional, one transaction each) and all other
    /// outcomes in one batched stats-only write (win 7), then exports the
    /// batch's outcome shares (skipped for an empty batch: div-zero guard).
    async fn scrape_all(self: &Arc<Self>, items: &[ScrapeItem], stop: &CancellationToken) {
        let semaphore = Arc::new(Semaphore::new(self.tuning.concurrency.max(1)));
        let mut in_flight = FuturesUnordered::new();
        for item in items.iter() {
            if stop.is_cancelled() {
                break;
            }
            let this = Arc::clone(self);
            let permit = Arc::clone(&semaphore);
            let item = item.clone();
            in_flight.push(async move {
                let _permit = permit.acquire_owned().await;
                this.scrape_one(&item).await
            });
        }
        let mut batch = Vec::new();
        // The drain respects `stop`: on cancellation the remaining
        // in-flight scrapes are dropped (their futures are cancelled) and
        // the completed prefix is still recorded, so shutdown never waits
        // for a full batch or a 60s lookup timeout.
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled() => break,
                done = in_flight.next() => {
                    match done {
                        Some(Some(done)) => batch.push(done),
                        Some(None) => {}
                        None => break,
                    }
                }
            }
        }
        self.finish(batch).await;
    }

    /// Writes one batch of verdicts: tombstone-ready rows per row (the
    /// conditional wipe must stay its own transaction with `note_removal`),
    /// everything else in one [`CrawlStore::record_scrapes`] call.
    async fn finish(&self, batch: Vec<(ScrapeItem, ScrapeVerdict)>) {
        let total = batch.len();
        if total == 0 {
            return;
        }
        let mut dead = 0u64;
        let mut unknown = 0u64;
        let mut records = Vec::with_capacity(total);
        for (item, verdict) in &batch {
            match verdict {
                ScrapeVerdict::Live { est } => {
                    metrics::counter!(METRIC_SCRAPES, "outcome" => "live").increment(1);
                    records.push((item.clone(), *est, 0));
                }
                ScrapeVerdict::Dead { est } => {
                    dead = dead.saturating_add(1);
                    let failures = item.scrape_failures.saturating_add(1);
                    metrics::counter!(METRIC_SCRAPES, "outcome" => "zero").increment(1);
                    records.push((item.clone(), *est, failures));
                }
                ScrapeVerdict::Unknown => {
                    metrics::counter!(METRIC_SCRAPES, "outcome" => "unknown").increment(1);
                    unknown = unknown.saturating_add(1);
                    // The claim already scheduled the next attempt. An unknown result has no new measurement.
                }
            }
        }
        if !records.is_empty()
            && let Err(e) = self.store.record_claimed_scrapes(&records).await
        {
            tracing::error!(error = %e, rows = records.len(), "record_scrapes failed");
        }
        let total = total as f64;
        metrics::gauge!(METRIC_ZERO_SEEDER_SHARE).set(dead as f64 / total);
        metrics::gauge!(METRIC_UNAWARE_SHARE).set(unknown as f64 / total);
    }

    /// Scrapes one claimed row and returns its verdict for the batch
    /// (`None` when the row was skipped before any lookup, so skips never
    /// dilute the shares). The lookup tries IPv4 first and skips IPv6 only
    /// on proven-live (win 3); death always needs both families.
    async fn scrape_one(&self, item: &ScrapeItem) -> Option<(ScrapeItem, ScrapeVerdict)> {
        let start = std::time::Instant::now();
        let report = self
            .dht
            .scrape_v4_first(
                item.dht_key,
                self.tuning.lookup_timeout,
                self.tuning.threshold,
            )
            .await;
        metrics::histogram!(crate::peers::METRIC_LOOKUP_DURATION, "kind" => "scrape")
            .record(start.elapsed());
        let verdict = classify(&report, self.tuning.threshold, self.dht.has_v6());
        Some((item.clone(), verdict))
    }

    /// Purges old scrape tombstones, gave-up queue rows, and trims removal
    /// memory.
    async fn sweep(&self) {
        match self
            .store
            .purge_tombstoned(self.tuning.purge_grace, MAX_PURGE_BATCH)
            .await
        {
            Ok(n) => {
                if n > 0 {
                    metrics::counter!(METRIC_PURGED).increment(n);
                    tracing::info!(purged = n, "scrape sweep purged tombstones");
                }
            }
            Err(e) => tracing::error!(error = %e, "purge_tombstoned failed"),
        }
        match sweep_gave_up(&self.store, self.tuning.gave_up_purge).await {
            Ok(n) => {
                if n > 0 {
                    metrics::counter!(METRIC_PURGED_GAVE_UP).increment(n);
                    tracing::info!(purged = n, "scrape sweep purged gave-up queue rows");
                }
            }
            Err(e) => tracing::error!(error = %e, "purge_gave_up failed"),
        }
        match self.store.trim_removed_keys(SCRAPE_REMOVED_KEYS_CAP).await {
            Ok(n) => {
                if n > 0 {
                    tracing::info!(trimmed = n, "scrape sweep trimmed removal memory");
                }
            }
            Err(e) => tracing::error!(error = %e, "trim_removed_keys failed"),
        }
        match self.store.removed_keys_count().await {
            Ok(n) => metrics::gauge!(METRIC_REMOVED_KEYS).set(n as f64),
            Err(e) => tracing::error!(error = %e, "removed_keys_count failed"),
        }
    }

    /// Sleeps with backoff between `SCRAPE_IDLE_MIN` and `SCRAPE_IDLE_MAX`;
    /// returns the next pause.
    async fn sleep(&self, pause: Duration, stop: &CancellationToken) -> Duration {
        tokio::select! {
            () = stop.cancelled() => {},
            () = tokio::time::sleep(pause) => {},
        }
        pause
            .saturating_mul(2)
            .min(SCRAPE_IDLE_MAX)
            .max(SCRAPE_IDLE_MIN)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::config::CrawlConfig;
    use crate::memstore::MemoryStore;

    fn empty_report(aware: usize, families_attempted: usize) -> ScrapeReport {
        ScrapeReport {
            peers: Vec::new(),
            seed_filters: Vec::new(),
            peer_filters: Vec::new(),
            aware,
            unaware: 0,
            throttled: false,
            sends: 0,
            families_attempted,
            empty_prefixes: Vec::new(),
        }
    }

    fn live_report(seeds: &[&str]) -> ScrapeReport {
        use std::net::IpAddr;
        let mut sd = dc4_dht::bloom::ScrapeBloom::empty();
        for s in seeds {
            sd.insert_ip(&s.parse::<IpAddr>().unwrap());
        }
        ScrapeReport {
            peers: Vec::new(),
            seed_filters: vec![sd.0],
            peer_filters: vec![[0u8; dc4_dht::bloom::BLOOM_LEN]],
            aware: 1,
            unaware: 0,
            throttled: false,
            sends: 0,
            families_attempted: 2,
            empty_prefixes: Vec::new(),
        }
    }

    #[test]
    fn strict_zero_needs_empty_filters_and_both_required_families() {
        let mut report = empty_report(1, 2);
        report.empty_prefixes = ["1.1.1.0", "2.2.2.0", "3.3.3.0"]
            .into_iter()
            .map(|ip| ip.parse().unwrap())
            .collect();
        assert_eq!(
            strict_verdict(&report, true, true, false),
            RetentionVerdict::Unknown
        );
        assert_eq!(
            strict_verdict(&report, true, false, true),
            RetentionVerdict::Unknown
        );
        assert_eq!(
            strict_verdict(&report, true, false, false),
            RetentionVerdict::Zero
        );
        let mut bits = [0; dc4_dht::bloom::BLOOM_LEN];
        bits[0] = 1;
        report.seed_filters.push(bits);
        assert_eq!(report.seeders_est(), Some(0));
        assert_eq!(
            strict_verdict(&report, true, false, false),
            RetentionVerdict::Positive(1)
        );
    }

    #[test]
    fn classify_maps_reports_to_verdicts() {
        // Live: aware estimate above the threshold.
        assert_eq!(
            classify(&live_report(&["9.9.9.9"]), 0, true),
            ScrapeVerdict::Live { est: 1 }
        );
        // Dead: aware estimate at or below the threshold over both families.
        let mut dead = live_report(&[]);
        dead.aware = 2;
        dead.seed_filters = vec![[0u8; dc4_dht::bloom::BLOOM_LEN]; 2];
        dead.peer_filters = vec![[0u8; dc4_dht::bloom::BLOOM_LEN]; 2];
        assert_eq!(classify(&dead, 0, true), ScrapeVerdict::Dead { est: 0 });
        // The same zero over one family is unknown while v6 is available
        // (the v6 pass might be live), but dead when it is not (no v6
        // sockets, so the v6 pass could never run).
        let mut single = dead.clone();
        single.families_attempted = 1;
        assert_eq!(classify(&single, 0, true), ScrapeVerdict::Unknown);
        assert_eq!(classify(&single, 0, false), ScrapeVerdict::Dead { est: 0 });
        // No aware responses: unknown with or without v6 (no estimate).
        assert_eq!(
            classify(&empty_report(0, 2), 0, true),
            ScrapeVerdict::Unknown
        );
        assert_eq!(
            classify(&empty_report(0, 0), 0, false),
            ScrapeVerdict::Unknown
        );
        // Threshold gates on the actual estimate: below is live, equal is dead.
        let r = live_report(&["9.9.9.9", "8.8.8.8"]);
        let est = r.seeders_est().expect("two seeds estimate");
        assert!(est > 0, "{est}");
        let as_u32 = u32::try_from(est).unwrap();
        assert_eq!(
            classify(&r, est.saturating_sub(1), true),
            ScrapeVerdict::Live { est: as_u32 }
        );
        assert_eq!(classify(&r, est, true), ScrapeVerdict::Dead { est: as_u32 });
    }

    #[test]
    fn tuning_carries_the_gave_up_purge_grace() {
        // Default 0 (immediate), straight through to the sweep.
        let tuning = ScrapeTuning::from_config(&CrawlConfig::default());
        assert_eq!(tuning.gave_up_purge, Duration::from_secs(0));
    }

    /// The sweep leg purges only gave-up rows older than the grace, with no
    /// DHT node involved.
    #[tokio::test(start_paused = true)]
    async fn sweep_gave_up_purges_only_old_gave_up_rows() {
        fn key(n: u8) -> dc4_core::DhtKey {
            dc4_core::DhtKey([n; 20])
        }
        let store = MemoryStore::new();
        for k in [key(41), key(42), key(43)] {
            store.enqueue(k);
        }
        // Gave up twice: k41 is old enough, k42 just gave up below.
        store.fail(&key(41)).await.unwrap();
        store.fail(&key(41)).await.unwrap();
        tokio::time::advance(Duration::from_secs(3601)).await;
        store.fail(&key(42)).await.unwrap();
        store.fail(&key(42)).await.unwrap();
        // k43 failed once: still retry-waiting, never purged.
        store.fail(&key(43)).await.unwrap();

        let hour = Duration::from_secs(3600);
        assert_eq!(sweep_gave_up(&store, hour).await.unwrap(), 1);
        // Only live rows are listed; the young gave-up row is kept but
        // hidden, which the zero-grace purge below proves.
        assert_eq!(store.pending_keys(), vec![key(43)]);
        // A zero grace takes the young gave-up row too, but never live rows.
        assert_eq!(sweep_gave_up(&store, Duration::ZERO).await.unwrap(), 1);
        assert_eq!(store.pending_keys(), vec![key(43)]);
    }
}
