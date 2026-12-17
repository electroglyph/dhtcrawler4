# Server investigation and improvement checklist

Reviewed 2026-12-17 around 04:40 UTC. Production ran 0.10.1, checkout `09cd6d4`. The crawl container started Dec 14 at 07:53 UTC. The original investigation was read-only. The subsequent rollout below changed the server. Checked items have been investigated or implemented as described.

## Rollout on Dec 17 UTC

- [x] Built the partial index concurrently and ran migration 19. Confirmed a production index scan and subsequent automatic sweeps below the slow-query threshold.
- [x] Deployed ordered pending-row locks and tested concurrent reversed batches against PostgreSQL 18. The old deadlock was identified from production logs. The regression test exercises concurrency without forcing the old interleaving.
- [x] Expanded the 15-minute monitor, deployed search repeat telemetry and tested a repeated search. The fingerprint cache holds no query text. Search invalidation semantics are unchanged.
- [x] Made positive tracker evidence immediately usable for initially unknown keys, within the existing live-key dial ceiling. A loopback regression test verifies the tracker peer can be tried after three failed dials.
- [x] Kept the five-minute retry and the existing DHT schedule. Opening with one query helped on loopback, but the short live sample showed 1,362 of 6,599 completed lookups sent packets versus 1,350 of 6,475 with normal scheduling. There was no clear live advantage.
- [x] Canceled the separate report and removed cohort assignment, the experimental overlay and the report generator. All keys use the same policy.

The pre-deployment baseline was 6,555 successful fetches/hour and 9.88% CPU steal. No sustained throughput increase has been established. The rollback image is `dhtcrawler4:before-tombstone-19`.

## Original findings

### 1. Database cleanup and writes

- [x] Match slow statements to the code and inspect query plans and lock errors.
- [x] **First change** — add a partial index on `torrents (deleted_at) WHERE deleted_at IS NOT NULL`. Test the migration on a representative copy and plan an online build for the live table. Keep the existing grace period, size ordering, change feed and locking guarantees.
- [x] Use the failure writer’s key order for estimate updates and test overlapping batches with reversed input order.

In 24 hours the crawler logged 512 slow statements. The 144 tombstone purges took a combined 1,860 seconds, median 10.8 seconds, maximum 53.3 seconds. Production EXPLAIN for the candidate selection with a one-hour grace and 10,000-row limit showed a sequential scan of roughly 4.2 million rows. At inspection time there was no index for that predicate.

Of 2,120 advisory lock timeouts, 1,519 (71.7%) fell within purge intervals reconstructed from log timestamps and elapsed times. These intervals occupied 2.15% of the day. In `crates/dc4-store/src/crawler.rs`, `purge_tombstoned` holds the shared change-feed lock during the scan. The indexer needs the exclusive lock and defers advancement on timeout (`indexer.rs`). Observed lag was zero at inspection. The overlap supports a contention explanation but does not establish the cause of the fetch decline.

Local PostgreSQL 18.7 test, one million synthetic rows, 100 eligible, one run each. The candidate SELECT FOR UPDATE returned 100 rows both times. The partial index changed a sequential scan to an index scan and reduced shared buffer accesses from 5,506 to 201 (21.83 ms to 0.09 ms). This excludes the production delete and feed writes. Production speedup remains unmeasured.

The other major slow query was the seen-count and last-seen update (304 calls, median 1.53 seconds). Those writes carry information used by retention and ranking. Profile again after fixing cleanup before changing batching. About 81% of cumulative torrent updates were HOT. Autovacuum was active. A single dead-row snapshot does not establish a vacuum problem. Pool snapshot showed 22 of 25 connections idle.

PostgreSQL also logged four pending-row lock timeouts and one deadlock between seeder updates and failure processing. The failure path orders locks by key, the estimate update has no explicit order. The 232 store-error outcomes in the monitoring window can include failed bookkeeping batches (`fetch.rs`), so the count cannot establish how much metadata was lost.

### 2. Discovery and falling output

- [x] Compare daily totals and within-deployment trends.
- [x] Extend `scripts/server-stats.sh` to retain admission counts by source, duplicate and blocked counts where available, sampler activity, dial counts, queue age and stage timings. Sample repeated first claims with bounded aggregate telemetry. These can include lease recovery as well as re-entry after purge.

| UTC day | Newly queued | Fetched | Fetched / queued |
|---|---:|---:|---:|
| Dec 12 | 37,759,294 | 256,140 | 0.68% |
| Dec 13 | 37,243,817 | 196,000 | 0.53% |
| Dec 14 | 34,829,423 | 202,083 | 0.58% |
| Dec 15 | 31,662,932 | 177,056 | 0.56% |
| Dec 16 | 31,070,318 | 163,050 | 0.52% |

Daily discovered counts newly queued keys, which can re-enter after purge. These ratios compare daily flows and do not track individual cohorts. Dec 12 predates the current deployment. Between Dec 15 and 16, queued volume fell 1.9% and fetches fell 7.9%. Lower yield accounts for most of that one-day drop. Both first and retry successes per hour fell about 8%. Historical source counts are missing, so catalog saturation and a change in source quality remain hypotheses. Since startup, sample admissions were about 88.5M and get_peers admissions 38.2M. Queue depth was 206k–255k against a 2M cap, drift zero. Oldest active item sampled was 6.5 minutes old.

### 3. Candidate selection

- [x] Check whether positive estimates already get priority and compare like attempts.

The following deltas cover Dec 16 04:45 through Dec 17 04:30 UTC, 96 samples from dc4-stats, no restart.

| Claim-time estimate | Retry attempts | Retry successes | Yield |
|---|---:|---:|---:|
| High | 143,986 | 5,572 | 3.87% |
| Low | 1,722,430 | 15,821 | 0.92% |
| Zero | 27,505,189 | 54,973 | 0.20% |
| Unknown | 1,193,708 | 3,176 | 0.27% |

The claim path already calls `claim_live` first. Tracker triage runs alongside lookup in `crates/dhtcrawler4/src/fetch.rs`. Only 102 of 30,650,581 first attempts had any estimate. The high-estimate advantage describes retries and cannot directly predict first-attempt gains. Zero estimates still produced 69% of retry successes.

### 4. Retry timing

- [x] Quantify the contribution of retries and check queue age.

First attempts returned 76,159 successes (0.248%). Retries returned 79,542 (0.260%), or 51.1% of successes. Keep retries enabled. No peers accounted for 57.19M of 61.22M outcomes. These counters do not show whether waiting longer helps.

### 5. DHT throughput

- [x] Distinguish local spacing, unanswered lookups and socket drops.
- [x] Record actual sends per traversal, including zero-send traversals. Use the existing loopback capacity replay to test scheduling across eligible hosts before changing production scheduling. Preserve per-host spacing and packet budgets.

Of 61.24M recorded lookup results, 41.62M combined a local refusal with no reply. Another 351k found peers despite a refusal. The label records any refusal during a traversal. It cannot identify how many queries actually left the host. Mean recorded lookup time was 1.87 seconds against 2.13 seconds total per key since startup, with overlapping stages. The crawler had 472 good IPv4 nodes and zero UDP receive-buffer errors. The share of lookups with throttling and no reply eased from 69.0% to 68.1% between Dec 15 and 16. Worsening throttling does not explain that day's decline.

### 6. CPU and host capacity

- [x] Check host time accounting and container limits.

Two CPUs, 39.6% idle, 9.9% steal, 14.1% soft interrupt time and 3.7% I/O wait in the 23h45m window. Daily steal stayed near 10% as output fell. No crawler CPU quota or cgroup throttling was observed. Available RAM was 7.4 GiB and root had 19 GiB free. No evidence supports expanding the pool, workers or RAM now.

### 7. Search and caching

- [x] Inspect the search histogram, cache invalidation and index freshness.
- [x] Measure repeated normalized searches within 30 seconds using aggregate counters before changing caching. Preserve immediate invalidation on deletions and segment removal.

Since startup, 119 hits, 6,501 stamp misses and 211 absent misses give a 1.74% hit rate. A stamp miss is recorded before checking whether that query was cached. These misses do not establish recoverable hits. The cache already tolerates append-only changes for up to 30 seconds (`crates/dc4-web/src/search_cache.rs`). Of 6,708 timed searches, 6,374 finished within 100 ms and 6,650 within 500 ms. Two search HTTP 503s were observed. Low priority.
