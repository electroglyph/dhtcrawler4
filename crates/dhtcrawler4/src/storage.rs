//! Disk telemetry shared by the sampler and crawler.

use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::config::StorageConfig;

pub(crate) const GIB: u64 = 1 << 30;

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Mount {
    pub device: u64,
    pub free: u64,
    pub capacity: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Sample {
    pub version: u8,
    pub instance: u64,
    pub number: u64,
    pub time: i64,
    pub interval: u64,
    pub catalog: Mount,
    pub wal: Mount,
    pub index: Mount,
}

fn mount(path: &Path) -> anyhow::Result<Mount> {
    let stat = rustix::fs::statvfs(path)?;
    Ok(Mount {
        device: std::fs::metadata(path)?.dev(),
        free: stat
            .f_bavail
            .checked_mul(stat.f_frsize)
            .ok_or_else(|| anyhow::anyhow!("free space overflow"))?,
        capacity: stat
            .f_blocks
            .checked_mul(stat.f_frsize)
            .ok_or_else(|| anyhow::anyhow!("filesystem capacity overflow"))?,
    })
}

impl Sample {
    fn continues(&self, previous: &Self) -> bool {
        self.instance == previous.instance
            && self.number >= previous.number
            && self.time >= previous.time
            && self.catalog.device == previous.catalog.device
            && self.wal.device == previous.wal.device
            && self.index.device == previous.index.device
    }

    pub(crate) fn valid(&self, config: &StorageConfig) -> bool {
        let age = chrono::Utc::now().timestamp().saturating_sub(self.time);
        self.version == 1
            && (self.interval == config.healthy_poll_secs || self.interval == config.low_poll_secs)
            && age >= -5
            && age <= i64::try_from(self.interval.saturating_mul(2)).unwrap_or(0)
            && [&self.catalog, &self.wal, &self.index]
                .into_iter()
                .all(|m| m.free <= m.capacity && m.capacity > 0)
            && self.catalog.capacity >= (config.min_free_gib + config.recovery_margin_gib) * GIB
    }
}

pub(crate) async fn read(config: &StorageConfig) -> anyhow::Result<Sample> {
    use tokio::io::AsyncReadExt;
    let mut bytes = Vec::new();
    tokio::fs::File::open(&config.sample_file)
        .await?
        .take(4097)
        .read_to_end(&mut bytes)
        .await?;
    anyhow::ensure!(bytes.len() <= 4096, "oversized storage sample");
    let sample: Sample = serde_json::from_slice(&bytes)?;
    anyhow::ensure!(sample.valid(config), "invalid or expired storage sample");
    Ok(sample)
}

pub(crate) async fn sample(
    config: &StorageConfig,
    catalog: PathBuf,
    index: PathBuf,
    wal: Option<PathBuf>,
    stop: CancellationToken,
) -> anyhow::Result<()> {
    let instance = rand::random();
    let mut number = 0;
    let mut healthy = 1u8;
    let temporary = config.sample_file.with_extension("tmp");
    loop {
        number += 1;
        let reading = (|| {
            let catalog_reading = mount(&catalog)?;
            let wal_reading = mount(wal.as_deref().unwrap_or(&catalog))?;
            let index_reading = mount(&index)?;
            let recovery = (config.min_free_gib + config.recovery_margin_gib) * GIB;
            if [&catalog_reading, &wal_reading, &index_reading]
                .iter()
                .all(|m| m.free >= recovery)
            {
                healthy = healthy.saturating_add(1);
            } else {
                healthy = 0;
            }
            Ok::<_, anyhow::Error>(Sample {
                version: 1,
                instance,
                number,
                time: chrono::Utc::now().timestamp(),
                interval: if healthy >= 2 {
                    config.healthy_poll_secs
                } else {
                    config.low_poll_secs
                },
                catalog: catalog_reading,
                wal: wal_reading,
                index: index_reading,
            })
        })();
        let interval = match reading {
            Ok(reading) => {
                let bytes = serde_json::to_vec(&reading)?;
                tokio::fs::write(&temporary, bytes).await?;
                tokio::fs::rename(&temporary, &config.sample_file).await?;
                reading.interval
            }
            Err(error) => {
                healthy = 0;
                let _ = tokio::fs::remove_file(&config.sample_file).await;
                tracing::warn!(%error, "storage sampling failed");
                config.low_poll_secs
            }
        };
        tokio::select! {
            () = stop.cancelled() => return Ok(()),
            () = tokio::time::sleep(Duration::from_secs(interval)) => {}
        }
    }
}

/// Reclaim retired generations when the index filesystem is low.
pub(crate) async fn clean_retired_index(
    config: StorageConfig,
    path: PathBuf,
    merges_paused: std::sync::Arc<std::sync::atomic::AtomicBool>,
    stop: CancellationToken,
) {
    if config.mode != crate::config::StorageMode::Active {
        return;
    }
    let mut interval = tokio::time::interval(Duration::from_secs(config.low_poll_secs));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            _ = interval.tick() => {}
        }
        let Ok(sample) = read(&config).await else {
            continue;
        };
        merges_paused.store(
            sample.index.free < config.reserve_gib * GIB,
            std::sync::atomic::Ordering::Relaxed,
        );
        if sample.index.free >= config.min_free_gib * GIB {
            continue;
        }
        let path = path.clone();
        let result = tokio::task::spawn_blocking(move || {
            dc4_search::IndexRoot::open(&path)?.cleanup(&[], crate::index::REBUILD_GRACE)
        })
        .await;
        match result {
            Ok(Ok(removed)) => metrics::counter!("dc4_storage_retired_generations_total")
                .increment(removed.len() as u64),
            Ok(Err(error)) => tracing::warn!(%error, "cleaning retired index generations failed"),
            Err(error) => tracing::warn!(%error, "index cleanup task failed"),
        }
    }
}

#[derive(Default)]
struct Pressure {
    last: Option<(u64, u64, [u64; 3])>,
    low: u8,
    recovered: u8,
    active: bool,
}

#[derive(PartialEq, Eq, Debug)]
enum SpaceAction {
    Wait,
    Cleanup,
    StartCleanup,
    Recovered,
}

impl Pressure {
    fn observe(&mut self, reading: &Sample, trigger: u64, recovery: u64) -> SpaceAction {
        let devices = [
            reading.catalog.device,
            reading.wal.device,
            reading.index.device,
        ];
        if let Some((instance, number, previous_devices)) = self.last {
            if instance == reading.instance && previous_devices == devices {
                if reading.number <= number {
                    return SpaceAction::Wait;
                }
            } else {
                *self = Self::default();
            }
        }
        self.last = Some((reading.instance, reading.number, devices));

        if reading.catalog.free >= recovery {
            self.low = 0;
            self.active = false;
            if reading.index.free >= recovery && reading.wal.free >= recovery {
                self.recovered = self.recovered.saturating_add(1);
                if self.recovered >= 2 {
                    return SpaceAction::Recovered;
                }
            } else {
                self.recovered = 0;
            }
            return SpaceAction::Wait;
        }
        self.recovered = 0;
        if self.active {
            return SpaceAction::Cleanup;
        }
        self.low = if reading.catalog.free < trigger {
            self.low.saturating_add(1)
        } else {
            0
        };
        if self.low >= 2 {
            self.active = true;
            SpaceAction::StartCleanup
        } else {
            SpaceAction::Wait
        }
    }
}

pub(crate) type SeedObservations = std::sync::Arc<
    std::sync::Mutex<std::collections::HashMap<dc4_core::DhtKey, chrono::DateTime<chrono::Utc>>>,
>;

pub(crate) struct IngestState {
    pub paused: std::sync::Arc<std::sync::atomic::AtomicBool>,
    pub retention_blocked: std::sync::Arc<std::sync::atomic::AtomicBool>,
    pub pending_seeds: SeedObservations,
}

/// Coordinator for space-driven catalog cleanup.
pub(crate) async fn run<S: crate::stores::CrawlStore>(
    config: StorageConfig,
    store: dc4_store::Store,
    scraper: std::sync::Arc<crate::scrape::Scraper<S>>,
    tracker: Option<std::sync::Arc<crate::tracker::TrackerHandle<S>>>,
    ingest: IngestState,
    stop: CancellationToken,
) {
    use crate::config::StorageMode;
    use crate::scrape::RetentionVerdict;
    use futures::{StreamExt, stream};
    use std::sync::atomic::Ordering;

    let IngestState {
        paused,
        retention_blocked,
        pending_seeds,
    } = ingest;
    if config.mode == StorageMode::Off {
        return;
    }
    let mut leader = None;
    let mut pressure = Pressure::default();
    let mut recovery_bytes = 0;
    let mut review_rows = 0;
    let mut stalled = false;
    let trigger = config.min_free_gib * GIB;
    let recovery = (config.min_free_gib + config.recovery_margin_gib) * GIB;
    let reserve = config.reserve_gib * GIB;
    let mut tick = tokio::time::interval(Duration::from_secs(2));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            _ = tick.tick() => {}
        }
        if config.mode == StorageMode::Active && leader.is_none() {
            match store.storage_leader().await {
                Ok(Some(connection)) => leader = Some(connection),
                Ok(None) => continue,
                Err(error) => {
                    tracing::warn!(%error, "acquiring storage leadership failed");
                    continue;
                }
            }
        }
        let reading = match read(&config).await {
            Ok(reading) => reading,
            Err(error) => {
                metrics::gauge!("dc4_storage_sample_valid").set(0);
                tracing::debug!(%error, "storage sample unavailable");
                pressure.low = 0;
                pressure.recovered = 0;
                pressure.active = false;
                continue;
            }
        };
        metrics::gauge!("dc4_storage_sample_valid").set(1);
        for (label, mount) in [
            ("catalog", &reading.catalog),
            ("wal", &reading.wal),
            ("index", &reading.index),
        ] {
            metrics::gauge!("dc4_storage_free_bytes", "mount" => label).set(mount.free as f64);
        }
        let critical = [&reading.catalog, &reading.wal, &reading.index]
            .iter()
            .any(|m| m.free < reserve);
        if config.mode == StorageMode::Active
            && (critical
                || (reading.wal.device != reading.catalog.device && reading.wal.free < trigger)
                || (reading.index.device != reading.catalog.device && reading.index.free < trigger))
        {
            paused.store(true, Ordering::Relaxed);
        }
        match pressure.observe(&reading, trigger, recovery) {
            SpaceAction::Recovered if config.mode == StorageMode::Active => {
                match store.finish_storage_episode().await {
                    Ok(()) => {
                        paused.store(false, Ordering::Relaxed);
                        stalled = false;
                        review_rows = 0;
                    }
                    Err(error) => tracing::warn!(%error, "ending storage episode failed"),
                }
                continue;
            }
            SpaceAction::StartCleanup => {
                recovery_bytes = reading.catalog.free;
                tracing::info!(
                    free_bytes = recovery_bytes,
                    start_bytes = trigger,
                    stop_bytes = recovery,
                    "catalog free space is below the cleanup threshold"
                );
            }
            SpaceAction::Cleanup => {}
            _ => continue,
        }
        if critical || stalled || retention_blocked.load(Ordering::Acquire) {
            continue;
        }
        if config.mode == StorageMode::Active {
            match store.storage_episode_blocked(config.episode_max_rows).await {
                Ok(false) => {}
                Ok(true) => {
                    paused.store(true, Ordering::Relaxed);
                    continue;
                }
                Err(error) => {
                    tracing::warn!(%error, "checking purge episode budget failed");
                    continue;
                }
            }
        }
        let candidates = match store.retention_candidates(config.batch_rows).await {
            Ok(candidates) => candidates,
            Err(error) => {
                tracing::warn!(%error, "selecting retention candidates failed");
                continue;
            }
        };
        let mut pending = stream::iter(candidates)
            .map(|candidate| {
                let scraper = &scraper;
                let tracker = &tracker;
                async move {
                    let mut verdict = scraper
                        .probe_with_timeout(
                            &candidate.keys,
                            Duration::from_secs((config.low_poll_secs / 2).max(1)),
                            true,
                        )
                        .await;
                    if verdict == RetentionVerdict::Zero
                        && let Some(tracker) = tracker
                    {
                        for key in &candidate.keys {
                            if let Ok(Some(count)) =
                                tokio::time::timeout(Duration::from_secs(5), tracker.triage(*key))
                                    .await
                                && count > 0
                            {
                                verdict = RetentionVerdict::Positive(
                                    i32::try_from(count).unwrap_or(i32::MAX),
                                );
                                break;
                            }
                        }
                    }
                    (candidate, verdict)
                }
            })
            .buffered(3);
        let mut confirmed = Vec::new();
        let deadline = tokio::time::sleep(Duration::from_secs(config.low_poll_secs));
        tokio::pin!(deadline);
        loop {
            let result = tokio::select! {
                () = stop.cancelled() => return,
                () = &mut deadline => break,
                result = pending.next() => result,
            };
            let Some((candidate, verdict)) = result else {
                break;
            };
            if verdict == RetentionVerdict::Zero {
                confirmed.push(candidate);
            } else if config.mode == StorageMode::Active {
                let (_, hold, _) = verdict.fields();
                if let Err(error) = store.reject_retention(&candidate, hold).await {
                    tracing::warn!(%error, "revoking retention candidate failed");
                    confirmed.clear();
                    break;
                }
            }
        }
        if confirmed.is_empty() {
            continue;
        }
        let current = match read(&config).await {
            Ok(current)
                if current.continues(&reading)
                    && current.catalog.free < recovery
                    && [&current.catalog, &current.wal, &current.index]
                        .iter()
                        .all(|m| m.free >= reserve) =>
            {
                current
            }
            _ => continue,
        };
        {
            let seeds = pending_seeds
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            confirmed.retain(|candidate| !candidate.keys.iter().any(|key| seeds.contains_key(key)));
        }
        if confirmed.is_empty() {
            continue;
        }
        if config.mode == StorageMode::Observe {
            metrics::counter!("dc4_storage_would_purge_total").increment(confirmed.len() as u64);
            continue;
        }
        if retention_blocked.load(Ordering::Acquire) {
            continue;
        }
        let Some(connection) = leader.as_mut() else {
            continue;
        };
        match store
            .purge_confirmed(
                connection,
                &confirmed,
                config.episode_max_rows,
                current.time,
            )
            .await
        {
            Ok(count) => {
                metrics::counter!("dc4_storage_purged_total").increment(count);
                review_rows += count;
                if review_rows >= config.review_rows.unsigned_abs() {
                    review_rows = 0;
                    if current.catalog.free <= recovery_bytes {
                        stalled = true;
                        paused.store(true, Ordering::Relaxed);
                        if let Err(error) = store.stall_storage_episode().await {
                            tracing::warn!(%error, "recording stalled cleanup failed");
                        }
                        tracing::warn!(
                            free_bytes = current.catalog.free,
                            "storage cleanup has not recovered disk space"
                        );
                    }
                    recovery_bytes = current.catalog.free;
                }
            }
            Err(error) => {
                if matches!(&error, dc4_store::StoreError::Database(db) if db.as_database_error().is_none())
                {
                    leader = None;
                }
                tracing::warn!(%error, "purging confirmed torrents failed");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{GIB, Mount, Pressure, Sample, SpaceAction};

    #[test]
    fn distinct_samples_start_and_stop_cleanup_at_exact_boundaries() {
        let mount = |free| Mount {
            device: 1,
            free: free * GIB,
            capacity: 44 * GIB,
        };
        let mut state = Pressure::default();
        let mut update = |number, free| {
            state.observe(
                &Sample {
                    version: 1,
                    instance: 1,
                    number,
                    time: 0,
                    interval: 60,
                    catalog: mount(free),
                    wal: mount(free),
                    index: mount(free),
                },
                8 * GIB,
                10 * GIB,
            )
        };
        assert_eq!(update(1, 8), SpaceAction::Wait);
        assert_eq!(update(2, 7), SpaceAction::Wait);
        assert_eq!(update(2, 7), SpaceAction::Wait);
        assert_eq!(update(3, 7), SpaceAction::StartCleanup);
        assert_eq!(update(4, 9), SpaceAction::Cleanup);
        assert_eq!(update(5, 10), SpaceAction::Wait);
        assert_eq!(update(5, 10), SpaceAction::Wait);
        assert_eq!(update(6, 10), SpaceAction::Recovered);
    }

    #[test]
    fn final_sample_rejects_replay_restart_and_remount() {
        let sample = || {
            let mount = || Mount {
                device: 1,
                free: 7 * GIB,
                capacity: 44 * GIB,
            };
            Sample {
                version: 1,
                instance: 8,
                number: 10,
                time: 100,
                interval: 60,
                catalog: mount(),
                wal: mount(),
                index: mount(),
            }
        };
        let previous = sample();
        let mut current = sample();
        assert!(current.continues(&previous));
        current.number -= 1;
        assert!(!current.continues(&previous));
        current.number += 2;
        assert!(current.continues(&previous));
        current.time -= 1;
        assert!(!current.continues(&previous));
        current.time += 1;
        current.instance += 1;
        assert!(!current.continues(&previous));
        current.instance -= 1;
        current.wal.device += 1;
        assert!(!current.continues(&previous));
    }

    #[test]
    fn free_space_default_and_override_use_gib() {
        let cfg =
            crate::config::from_toml_str("", [("DC4_STORAGE__MIN_FREE_GIB".into(), "6".into())])
                .unwrap();
        assert_eq!(cfg.storage.min_free_gib, 6);
        assert_eq!(cfg.storage.recovery_margin_gib, 2);
        assert_eq!(cfg.storage.healthy_poll_secs, 300);
        assert_eq!(cfg.storage.low_poll_secs, 60);
        assert!(
            crate::config::from_toml_str("[storage]\nmin_free_gib = 0", std::iter::empty())
                .is_err()
        );
    }
}
