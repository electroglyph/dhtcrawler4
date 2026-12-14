-- Keep historical counts in shard zero. Spread new updates across a bounded
-- set of rows, stable per backend, within the original write transaction.
ALTER TABLE stats_daily RENAME TO stats_daily_shards;
ALTER TABLE stats_daily_shards
    DROP CONSTRAINT stats_daily_pkey,
    ADD COLUMN shard smallint NOT NULL DEFAULT 0 CHECK (shard BETWEEN 0 AND 255),
    ADD PRIMARY KEY (day, shard);
ALTER TABLE stats_daily_shards ALTER COLUMN shard SET DEFAULT (pg_backend_pid() % 256);

CREATE VIEW stats_daily AS
SELECT day, sum(discovered)::bigint AS discovered, sum(fetched)::bigint AS fetched,
       sum(fetch_failed)::bigint AS fetch_failed
FROM stats_daily_shards GROUP BY day;

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'dc4_web') THEN
        REVOKE SELECT ON stats_daily_shards FROM dc4_web;
        GRANT SELECT ON stats_daily TO dc4_web;
    END IF;
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'dc4_crawler') THEN
        GRANT SELECT ON stats_daily TO dc4_crawler;
    END IF;
END $$;
