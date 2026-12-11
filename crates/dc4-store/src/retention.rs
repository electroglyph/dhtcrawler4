//! Fenced catalog deletion and durable free-space episode accounting.

use chrono::{DateTime, Utc};
use dc4_core::DhtKey;
use sqlx::{Connection, PgConnection};

use crate::{Result, ScrapeItem, Store, StoreError, get, lock_change_shared, lock_keys};

/// Catalog state observed before a retention probe.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionTarget {
    pub id: i64,
    pub keys: Vec<DhtKey>,
    seen: DateTime<Utc>,
    sequence: i64,
    scraped: Option<DateTime<Utc>>,
    checked: DateTime<Utc>,
}

impl RetentionTarget {
    fn from_row(row: &sqlx::postgres::PgRow) -> Result<Self> {
        let key: Vec<u8> = get(row, "dht_key")?;
        let v1: Option<Vec<u8>> = get(row, "info_hash_v1")?;
        let v2: Option<Vec<u8>> = get(row, "v2_prefix")?;
        let mut keys = Vec::new();
        for key in std::iter::once(key).chain(v1).chain(v2) {
            let key = DhtKey::from_slice(&key).map_err(|e| StoreError::Corrupt(e.to_string()))?;
            if !keys.contains(&key) {
                keys.push(key);
            }
        }
        Ok(Self {
            id: get(row, "id")?,
            keys,
            seen: get(row, "last_seen_at")?,
            sequence: get(row, "change_seq")?,
            scraped: get(row, "last_scraped_at")?,
            checked: get(row, "checked")?,
        })
    }
}

const TARGET: &str = "t.id, t.dht_key, t.info_hash_v1,
    substring(t.info_hash_v2 FROM 1 FOR 20) AS v2_prefix, t.last_seen_at,
    t.change_seq, t.last_scraped_at, statement_timestamp() AS checked";
const ELIGIBLE: &str = "t.deleted_at IS NULL AND t.zero_rounds >= 3
    AND t.first_seen_at <= now() - interval '30 days'
    AND t.zero_since >= s.evidence_cutoff
    AND t.zero_latest >= now() - interval '48 hours'
    AND coalesce(t.last_scraped_at, '-infinity') <= t.zero_latest
    AND coalesce(t.retention_hold_until, '-infinity') <= now()";

impl Store {
    /// Claim due rows and return their current aliases without another round trip.
    pub async fn claim_retention(
        &self,
        limit: i64,
        lease_secs: u64,
    ) -> Result<Vec<(ScrapeItem, RetentionTarget)>> {
        let sql = format!(
            "WITH picked AS (
            SELECT id FROM torrents WHERE deleted_at IS NULL AND retention_due_at <= now()
            ORDER BY retention_due_at, id LIMIT $1 FOR UPDATE SKIP LOCKED
        ), leased AS (
            UPDATE torrents t SET last_scraped_at=clock_timestamp(),
                retention_due_at=clock_timestamp()+make_interval(secs=>$2)
            FROM picked WHERE t.id=picked.id RETURNING t.*
        )
        SELECT {TARGET}, t.seeders_est, t.scrape_failures FROM leased t"
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(limit)
            .bind(lease_secs as f64)
            .fetch_all(&self.pool)
            .await?
            .iter()
            .map(|row| Ok((ScrapeItem::from_row(row)?, RetentionTarget::from_row(row)?)))
            .collect()
    }

    /// Record a strict zero, an unknown, or a positive hold in seconds.
    pub async fn record_retention(
        &self,
        item: &ScrapeItem,
        zero: bool,
        hold: i64,
        estimate: Option<i32>,
        next_probe: std::time::Duration,
    ) -> Result<()> {
        sqlx::query("UPDATE torrents SET
            zero_rounds = CASE WHEN NOT $5 THEN 0
                WHEN zero_since < storage_state.evidence_cutoff OR zero_latest < now() - interval '48 hours' OR zero_latest IS NULL THEN 1
                WHEN zero_latest <= now() - interval '12 hours' THEN least(zero_rounds + 1, 8)
                ELSE zero_rounds END,
            zero_since = CASE WHEN NOT $5 THEN NULL
                WHEN zero_since < storage_state.evidence_cutoff OR zero_latest < now() - interval '48 hours' OR zero_latest IS NULL THEN now() ELSE zero_since END,
            zero_latest = CASE WHEN NOT $5 THEN NULL
                WHEN zero_since < storage_state.evidence_cutoff OR zero_latest IS NULL OR zero_latest <= now() - interval '12 hours' THEN now() ELSE zero_latest END,
            retention_hold_until = CASE WHEN $6 > 0 THEN greatest(retention_hold_until, now() + make_interval(secs => $6)) ELSE retention_hold_until END,
            retention_positive_at = CASE WHEN $6 > 0 THEN now() ELSE retention_positive_at END,
            seeders_est = coalesce($7, seeders_est),
            seeders_measured_at = CASE WHEN $7 IS NOT NULL THEN now() ELSE seeders_measured_at END,
            last_scraped_at = now(),
            retention_due_at = now() + make_interval(secs => $8)
            FROM storage_state WHERE id=$1 AND last_seen_at=$2 AND change_seq=$3 AND last_scraped_at=$4 AND deleted_at IS NULL")
            .bind(item.id).bind(item.last_seen_at).bind(item.change_seq).bind(item.claimed_at)
            .bind(zero).bind(hold as f64).bind(estimate).bind(next_probe.as_secs_f64())
            .execute(&self.pool).await?;
        Ok(())
    }

    /// Obtain a bounded rank-ordered slice for final probe.
    pub async fn retention_candidates(&self, limit: i64) -> Result<Vec<RetentionTarget>> {
        let sql = format!("SELECT {TARGET} FROM torrents t CROSS JOIN storage_state s WHERE {ELIGIBLE}
            ORDER BY t.zero_rounds DESC, t.zero_since, coalesce(t.retention_positive_at,t.first_seen_at), t.first_seen_at,t.id LIMIT $1");
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(limit)
            .fetch_all(&self.pool)
            .await?
            .iter()
            .map(RetentionTarget::from_row)
            .collect()
    }

    /// Persist original seed announcement times so retries cannot extend holds.
    pub async fn refresh_observed_seeds(
        &self,
        observations: &[(DhtKey, DateTime<Utc>)],
    ) -> Result<u64> {
        let (keys, times): (Vec<&[u8]>, Vec<_>) = observations
            .iter()
            .map(|(key, time)| (key.as_bytes().as_slice(), *time))
            .unzip();
        let result = sqlx::query(
            "WITH observations AS (
                SELECT t.id, max(o.seen) AS seen FROM unnest($1::bytea[], $2::timestamptz[]) o(key,seen)
                JOIN torrents t ON t.dht_key=o.key OR t.info_hash_v1=o.key OR substring(t.info_hash_v2 FROM 1 FOR 20)=o.key
                GROUP BY t.id
            )
            UPDATE torrents t SET zero_rounds=0, zero_since=NULL, zero_latest=NULL,
                scrape_failures=0, last_seen_at=greatest(t.last_seen_at, o.seen),
                last_scraped_at=clock_timestamp(), retention_positive_at=o.seen,
                retention_hold_until=greatest(t.retention_hold_until,o.seen+interval '24 hours')
            FROM observations o WHERE o.id=t.id AND t.deleted_at IS NULL
                AND (t.retention_positive_at IS NULL OR o.seen>t.retention_positive_at)
                AND (t.zero_since IS NULL OR o.seen>=t.zero_since)",
        ).bind(keys).bind(times).execute(&self.pool).await?;
        Ok(result.rows_affected())
    }

    /// Invalidate historical evidence if a crawler may have lost live observations.
    pub async fn invalidate_retention(&self) -> Result<()> {
        sqlx::query("UPDATE storage_state SET evidence_cutoff = clock_timestamp()")
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// End an episode after two recovery observations.
    pub async fn finish_storage_episode(&self) -> Result<()> {
        sqlx::query(
            "UPDATE storage_state SET episode_active=false, episode_stalled=false, episode_rows=0 WHERE episode_active",
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Stop this episode at its durable row cap or after a failed space review.
    pub async fn storage_episode_blocked(&self, limit: i64) -> Result<bool> {
        Ok(
            sqlx::query_scalar("SELECT episode_stalled OR episode_rows >= $1 FROM storage_state")
                .bind(limit)
                .fetch_one(&self.pool)
                .await?,
        )
    }

    /// Remember failed reclamation across crawler restarts.
    pub async fn stall_storage_episode(&self) -> Result<()> {
        sqlx::query("UPDATE storage_state SET episode_stalled=true WHERE episode_active")
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Commit confirmed deletions, cooldowns and budget together.
    pub async fn purge_confirmed(
        &self,
        connection: &mut PgConnection,
        targets: &[RetentionTarget],
        limit: i64,
        sample_time: i64,
    ) -> Result<u64> {
        let mut tx = connection.begin().await?;
        sqlx::query("SET LOCAL lock_timeout = '200ms'")
            .execute(&mut *tx)
            .await?;
        sqlx::query("SET LOCAL statement_timeout = '500ms'")
            .execute(&mut *tx)
            .await?;
        let state = sqlx::query("SELECT episode_rows, episode_stalled,
            coalesce(last_batch >= to_timestamp($1), false) AS already_used FROM storage_state FOR UPDATE")
            .bind(sample_time as f64).fetch_one(&mut *tx).await?;
        let rows: i64 = get(&state, "episode_rows")?;
        if rows >= limit
            || get::<bool>(&state, "already_used")?
            || get::<bool>(&state, "episode_stalled")?
        {
            return Ok(0);
        }
        lock_change_shared(&mut tx).await?;
        let keys: Vec<&[u8]> = targets
            .iter()
            .flat_map(|target| target.keys.iter())
            .map(|key| key.as_bytes().as_slice())
            .collect();
        lock_keys(&mut tx, &keys).await?;
        let mut removed = 0i64;
        for target in targets
            .iter()
            .take(usize::try_from(limit.saturating_sub(rows)).unwrap_or(0))
        {
            if delete_one(&mut tx, target).await? {
                removed = removed.saturating_add(1);
            }
        }
        sqlx::query("UPDATE storage_state SET episode_active=true, episode_rows=episode_rows+$1, last_batch=to_timestamp($2)")
            .bind(removed).bind(sample_time as f64).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(removed.unsigned_abs())
    }
}

async fn delete_one(tx: &mut PgConnection, target: &RetentionTarget) -> Result<bool> {
    let sql = format!(
        "DELETE FROM torrents t USING storage_state s WHERE {ELIGIBLE}
        AND t.id=$1 AND t.change_seq=$2 AND t.last_seen_at=$3
        AND t.last_scraped_at IS NOT DISTINCT FROM $4
        AND $5 >= greatest(s.evidence_cutoff, now() - interval '15 minutes') RETURNING t.id"
    );
    let id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
        .bind(target.id)
        .bind(target.sequence)
        .bind(target.seen)
        .bind(target.scraped)
        .bind(target.checked)
        .fetch_optional(&mut *tx)
        .await?;
    let Some(id) = id else { return Ok(false) };
    sqlx::query(
        "INSERT INTO purged_torrents(torrent_id,purged_seq) VALUES ($1,nextval('change_seq'))",
    )
    .bind(id)
    .execute(&mut *tx)
    .await?;
    for key in &target.keys {
        sqlx::query(crate::crawler::NOTE_REMOVAL_SQL)
            .bind(key.as_bytes().as_slice())
            .execute(&mut *tx)
            .await?;
    }
    Ok(true)
}

impl Store {
    /// Revoke candidate status if its final observation is inconclusive or positive.
    pub async fn reject_retention(&self, target: &RetentionTarget, hold: i64) -> Result<()> {
        sqlx::query("UPDATE torrents SET zero_rounds=0, zero_since=NULL, zero_latest=NULL,
            retention_positive_at=CASE WHEN $5>0 THEN now() ELSE retention_positive_at END,
            retention_hold_until=CASE WHEN $5>0 THEN greatest(retention_hold_until,now()+make_interval(secs=>$5)) ELSE retention_hold_until END
            WHERE id=$1 AND change_seq=$2 AND last_seen_at=$3 AND last_scraped_at IS NOT DISTINCT FROM $4")
            .bind(target.id).bind(target.sequence).bind(target.seen).bind(target.scraped)
            .bind(hold as f64).execute(&self.pool).await?;
        Ok(())
    }
}

impl Store {
    /// Hold leadership on a detached connection so cancellation releases the lock.
    pub async fn storage_leader(&self) -> Result<Option<sqlx::PgConnection>> {
        let mut connection = self.pool.acquire().await?.detach();
        let locked = sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_lock($1)")
            .bind(0x6463_3473_746f_0001_i64)
            .fetch_one(&mut connection)
            .await?;
        if !locked {
            return Ok(None);
        }
        sqlx::query("UPDATE storage_state SET evidence_cutoff=clock_timestamp()")
            .execute(&mut connection)
            .await?;
        Ok(Some(connection))
    }
}
