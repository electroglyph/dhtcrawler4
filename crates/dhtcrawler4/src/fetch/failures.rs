//! One bounded completion writer for the crawler's PostgreSQL pool.
//! Each submission corresponds to an indivisible worker batch.
use super::*;
use dc4_store::Store;
use tokio::sync::oneshot;

const WRITE_LIMIT: Duration = Duration::from_secs(5);
const GROUPS: usize = 8;
const HOLD: Duration = Duration::from_millis(2);
const HEADROOM: Duration = Duration::from_secs(1);

struct Submission {
    items: Vec<PendingItem>,
    deadline: Instant,
    done: oneshot::Sender<bool>,
}

#[derive(Clone)]
pub(super) struct Writer(mpsc::Sender<Submission>);

impl Writer {
    pub(super) fn start(db: Store, tasks: &mut tokio::task::JoinSet<()>) -> Self {
        let (tx, rx) = mpsc::channel(64);
        tasks.spawn(run(db, rx));
        Self(tx)
    }

    pub(super) async fn submit(&self, items: Vec<PendingItem>, expires: Instant) -> bool {
        let now = Instant::now();
        // Use the original lease even if renewal succeeded. Never spend
        // additional time coalescing a group near its original deadline.
        let deadline = after(now, HOLD).min(expires.checked_sub(HEADROOM).unwrap_or(now));
        let (done, ack) = oneshot::channel();
        if self
            .0
            .send_timeout(
                Submission {
                    items,
                    deadline,
                    done,
                },
                WRITE_LIMIT,
            )
            .await
            .is_err()
        {
            return false;
        }
        ack.await.unwrap_or(false)
    }
}

async fn persist(db: &Store, items: &[PendingItem]) -> Result<(), StoreError> {
    let keys = items.iter().map(|i| i.dht_key).collect::<Vec<_>>();
    db.with_claims(items).fail_batch(&keys).await
}

async fn flush(db: &Store, groups: Vec<Submission>) {
    let mut keys = HashSet::new();
    let distinct = groups
        .iter()
        .flat_map(|g| &g.items)
        .all(|item| keys.insert(item.dht_key));
    let result = if distinct {
        let items = groups
            .iter()
            .flat_map(|g| &g.items)
            .cloned()
            .collect::<Vec<_>>();
        metrics::histogram!("dc4_failure_group_keys").record(items.len() as f64);
        persist(db, &items).await
    } else {
        // Never merge two owners of a key into a single token map.
        Err(StoreError::LostClaim)
    };
    let isolate = matches!(result, Err(StoreError::LostClaim)) && groups.len() > 1;
    if let Err(error) = &result {
        tracing::warn!(%error, isolate, "failure group rejected");
    }
    for g in groups {
        // LostClaim occurs before commit. Never retry an ambiguous SQL error.
        let ok = if isolate {
            persist(db, &g.items).await.is_ok()
        } else {
            result.is_ok()
        };
        let _ = g.done.send(ok);
    }
}

async fn run(db: Store, mut rx: mpsc::Receiver<Submission>) {
    // Closing all senders drains the channel before the supervisor joins us.
    while let Some(first) = rx.recv().await {
        let mut deadline = first.deadline;
        let mut groups = vec![first];
        while groups.len() < GROUPS {
            if let Ok(next) = rx.try_recv() {
                deadline = deadline.min(next.deadline);
                groups.push(next);
                continue;
            }
            if Instant::now() >= deadline {
                break;
            }
            let Ok(Some(next)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
                break;
            };
            deadline = deadline.min(next.deadline);
            groups.push(next);
        }
        // Bound the entire flush, including pool acquisition and stale
        // group isolation. The bounded FIFO thus also bounds ack waits.
        // Dropping remaining senders reports failure without retrying a
        // possibly committed transaction.
        if tokio::time::timeout(WRITE_LIMIT, flush(&db, groups))
            .await
            .is_err()
        {
            tracing::warn!("failure write timed out");
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use dc4_store::Observation;

    async fn fixture(pool: sqlx::PgPool) -> (Store, Vec<PendingItem>) {
        let store = Store::from_pool(pool);
        store.migrate().await.unwrap();
        let batch: Vec<_> = (0..64)
            .map(|i| Observation {
                key: DhtKey([i; 20]),
                sightings: 1,
                priority: false,
            })
            .collect();
        store.observe(&batch, 100).await.unwrap();
        let claims = store.claim(64, CLAIM_LEASE).await.unwrap();
        assert_eq!(claims.len(), 64);
        (store, claims)
    }

    #[sqlx::test(migrations = false)]
    async fn blocked_row_does_not_stall_following_writes(pool: sqlx::PgPool) {
        let (db, claims) = fixture(pool).await;
        let mut lock = db.pool().begin().await.unwrap();
        sqlx::query("SELECT 1 FROM pending WHERE dht_key = $1 FOR UPDATE")
            .bind(claims[0].dht_key.as_bytes().as_slice())
            .execute(&mut *lock)
            .await
            .unwrap();
        let mut tasks = tokio::task::JoinSet::new();
        let writer = Writer::start(db.clone(), &mut tasks);
        tokio::time::timeout(WRITE_LIMIT, async {
            let expires = after(Instant::now(), CLAIM_LEASE);
            assert!(!writer.submit(claims[..8].to_vec(), expires).await);
            assert!(writer.submit(claims[8..16].to_vec(), expires).await);
        })
        .await
        .unwrap();
        lock.rollback().await.unwrap();
        drop(writer);
        tasks.join_all().await;
        assert_eq!(db.daily_stats(1).await.unwrap()[0].fetch_failed, 8);
    }

    #[sqlx::test(migrations = false)]
    async fn stale_group_rolls_back_and_does_not_poison_other_groups(pool: sqlx::PgPool) {
        let (db, mut claims) = fixture(pool).await;
        claims[0].claim_token = -1;
        let mut groups = Vec::new();
        let mut replies = Vec::new();
        for items in claims.chunks(8) {
            let (done, rx) = oneshot::channel();
            replies.push(rx);
            groups.push(Submission {
                items: items.to_vec(),
                deadline: Instant::now(),
                done,
            });
        }
        // Bound the entire flush, including pool acquisition and stale
        // group isolation. The bounded FIFO thus also bounds ack waits.
        // Dropping remaining senders reports failure without retrying a
        // possibly committed transaction.
        if tokio::time::timeout(WRITE_LIMIT, flush(&db, groups))
            .await
            .is_err()
        {
            tracing::warn!("failure write timed out");
        }
        for (i, rx) in replies.into_iter().enumerate() {
            assert_eq!(rx.await.unwrap(), i != 0);
        }
        assert_eq!(db.daily_stats(1).await.unwrap()[0].fetch_failed, 56);
        // Simulate a lost acknowledgement. Replaying the same token cannot
        // move the backoff or increment the counter a second time.
        assert!(matches!(
            persist(&db, &claims[8..]).await,
            Err(StoreError::LostClaim)
        ));
        assert_eq!(db.daily_stats(1).await.unwrap()[0].fetch_failed, 56);
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM pending WHERE attempts=0 AND lease_until IS NOT NULL"
            )
            .fetch_one(db.pool())
            .await
            .unwrap(),
            8
        );
    }

    #[sqlx::test(migrations = false)]
    async fn closed_writer_drains_and_records_once_even_if_receiver_drops(pool: sqlx::PgPool) {
        let (db, claims) = fixture(pool).await;
        let (tx, rx) = mpsc::channel(8);
        for items in claims.chunks(8) {
            let (done, ack) = oneshot::channel();
            drop(ack);
            tx.send(Submission {
                items: items.to_vec(),
                deadline: Instant::now(),
                done,
            })
            .await
            .unwrap();
        }
        drop(tx);
        run(db.clone(), rx).await;
        assert_eq!(db.daily_stats(1).await.unwrap()[0].fetch_failed, 64);
        let saved: i64=sqlx::query_scalar("SELECT count(*) FROM pending WHERE attempts=1 AND lease_until IS NULL AND next_attempt_at=last_attempt_at + interval '5 minutes'").fetch_one(db.pool()).await.unwrap();
        assert_eq!(saved, 64);
    }

    #[sqlx::test(migrations = false)]
    async fn disconnected_backend_rolls_back_without_duplicate_attempts(pool: sqlx::PgPool) {
        let (db, claims) = fixture(pool).await;
        // Terminate only this test connection inside the disposable SQLx
        // database after the UPDATE, before the daily increment can commit.
        sqlx::raw_sql(
            "CREATE FUNCTION disconnect_writer() RETURNS trigger LANGUAGE plpgsql AS
            $$ BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NULL; END $$;
            CREATE TRIGGER drop_connection AFTER UPDATE ON pending
            FOR EACH STATEMENT EXECUTE FUNCTION disconnect_writer()",
        )
        .execute(db.pool())
        .await
        .unwrap();
        let mut tasks = tokio::task::JoinSet::new();
        let writer = Writer::start(db.clone(), &mut tasks);
        assert!(!writer.submit(claims[..8].to_vec(), Instant::now()).await);
        sqlx::query("DROP TRIGGER drop_connection ON pending")
            .execute(db.pool())
            .await
            .unwrap();
        assert_eq!(db.daily_stats(1).await.unwrap()[0].fetch_failed, 0);
        assert!(writer.submit(claims[..8].to_vec(), Instant::now()).await);
        drop(writer);
        tasks.join_all().await;
        assert_eq!(db.daily_stats(1).await.unwrap()[0].fetch_failed, 8);
    }

    #[sqlx::test(migrations = false)]
    async fn concurrent_submissions_share_one_transaction(pool: sqlx::PgPool) {
        let (db, claims) = fixture(pool).await;
        let mut tasks = tokio::task::JoinSet::new();
        let writer = Writer::start(db.clone(), &mut tasks);
        let expires = after(Instant::now(), CLAIM_LEASE);
        let completed = futures::future::join_all(
            claims
                .chunks(8)
                .map(|items| writer.submit(items.to_vec(), expires)),
        )
        .await;
        assert!(completed.into_iter().all(|ok| ok));
        drop(writer);
        tasks.join_all().await;
        let transactions: i64 =
            sqlx::query_scalar("SELECT count(DISTINCT xmin::text) FROM pending WHERE attempts=1")
                .fetch_one(db.pool())
                .await
                .unwrap();
        assert_eq!(transactions, 1);
        assert_eq!(db.daily_stats(1).await.unwrap()[0].fetch_failed, 64);
    }
    // Run with a private postgres cluster and pg_stat_statements preloaded.
    #[sqlx::test(migrations = false)]
    #[ignore = "isolated PostgreSQL performance replay"]
    async fn paced_failure_replay(pool: sqlx::PgPool) {
        let db = Store::from_pool(pool.clone());
        db.migrate().await.unwrap();
        sqlx::query("CREATE EXTENSION pg_stat_statements")
            .execute(&pool)
            .await
            .unwrap();
        let mut previous_ms = 0.0;
        for queued in [false, true, true, false] {
            sqlx::query("TRUNCATE pending, stats_daily_shards")
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("INSERT INTO pending(dht_key) SELECT substring(sha256(int8send(i)),1,20) FROM generate_series(1::bigint,4096) i").execute(&pool).await.unwrap();
            let mut items = vec![];
            while items.len() < 4096 {
                let next = db.claim(512, CLAIM_LEASE).await.unwrap();
                assert_eq!(next.len(), 512);
                items.extend(next);
            }
            let mut tasks = tokio::task::JoinSet::new();
            let writer = Writer::start(db.clone(), &mut tasks);
            let mut requests = tokio::task::JoinSet::new();
            let start = Instant::now();
            for (i, batch) in items.chunks(8).enumerate() {
                // A burst of eight groups followed by a pause. Average
                // 1024 keys/s. Same input and lease deadlines in both arms.
                tokio::time::sleep_until(start + Duration::from_micros(62500 * (i as u64 / 8)))
                    .await;
                let items = batch.to_vec();
                let db = db.clone();
                let w = writer.clone();
                requests.spawn(async move {
                    let start = Instant::now();
                    if queued {
                        assert!(w.submit(items, after(start, CLAIM_LEASE)).await);
                    } else {
                        persist(&db, &items).await.unwrap();
                    }
                    start.elapsed().as_micros()
                });
            }
            drop(writer);
            let mut times = requests.join_all().await;
            tasks.join_all().await;
            times.sort_unstable();
            let (transactions,records):(i64,i64)=sqlx::query_as("SELECT count(DISTINCT xmin::text),count(*) FROM pending WHERE attempts=1 AND lease_until IS NULL").fetch_one(&pool).await.unwrap();
            assert_eq!(records, 4096);
            assert_eq!(db.daily_stats(1).await.unwrap()[0].fetch_failed, 4096);
            let db_ms:f64=sqlx::query_scalar("SELECT sum(total_exec_time) FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database()) AND (query LIKE 'WITH locked AS MATERIALIZED%' OR query LIKE 'UPDATE pending SET attempts%' OR query LIKE 'INSERT INTO stats_daily_shards%')").fetch_one(&pool).await.unwrap();
            eprintln!(
                "queued={queued} transactions={transactions} median_us={} p99_us={} db_ms={}",
                times[256],
                times[506],
                db_ms - previous_ms
            );
            previous_ms = db_ms;
        }
    }
}
