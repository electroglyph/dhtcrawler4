-- For a populated catalog, prebuild concurrently before running migrate.
CREATE INDEX IF NOT EXISTS torrents_tombstone_due ON torrents (deleted_at)
    WHERE deleted_at IS NOT NULL;

-- An interrupted concurrent build leaves an unusable index with the same name.
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_index
                   WHERE indexrelid = 'torrents_tombstone_due'::regclass
                     AND indrelid = 'torrents'::regclass AND indisvalid) THEN
        RAISE EXCEPTION 'invalid torrents_tombstone_due index, rebuild before retrying';
    END IF;
END $$;
