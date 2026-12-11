ALTER TABLE torrents
    ADD COLUMN retention_due_at timestamptz NOT NULL DEFAULT '-infinity',
    ADD COLUMN zero_since timestamptz,
    ADD COLUMN zero_latest timestamptz,
    ADD COLUMN zero_rounds integer NOT NULL DEFAULT 0 CHECK (zero_rounds BETWEEN 0 AND 8),
    ADD COLUMN retention_hold_until timestamptz,
    ADD COLUMN retention_positive_at timestamptz;

CREATE INDEX torrents_retention_due ON torrents (retention_due_at, id)
    WHERE deleted_at IS NULL;
CREATE INDEX torrents_retention_rank ON torrents
    (zero_rounds DESC, zero_since, (coalesce(retention_positive_at, first_seen_at)), first_seen_at, id)
    WHERE deleted_at IS NULL AND zero_rounds >= 3;
CREATE INDEX purged_torrents_age ON purged_torrents (purged_at, torrent_id);

CREATE TABLE storage_state (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    episode_active boolean NOT NULL DEFAULT false,
    episode_stalled boolean NOT NULL DEFAULT false,
    episode_rows bigint NOT NULL DEFAULT 0,
    last_batch timestamptz,
    replay_floor bigint NOT NULL DEFAULT 0,
    evidence_cutoff timestamptz NOT NULL DEFAULT now()
);
INSERT INTO storage_state DEFAULT VALUES;

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'dc4_crawler') THEN
        GRANT UPDATE (retention_due_at, zero_since, zero_latest, zero_rounds, retention_hold_until, retention_positive_at)
            ON torrents TO dc4_crawler;
        GRANT SELECT, UPDATE ON storage_state TO dc4_crawler;
    END IF;
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'dc4_indexer') THEN
        GRANT SELECT ON storage_state TO dc4_indexer;
    END IF;
END $$;
