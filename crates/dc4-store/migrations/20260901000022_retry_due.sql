-- For a populated queue, prebuild concurrently before running migrate.
CREATE INDEX IF NOT EXISTS pending_retry_due ON pending (next_attempt_at)
    WHERE NOT gave_up AND attempts > 0;

-- An interrupted concurrent build leaves an unusable index with the same name.
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_index
                   WHERE indexrelid = 'pending_retry_due'::regclass
                     AND indrelid = 'pending'::regclass AND indisvalid) THEN
        RAISE EXCEPTION 'invalid pending_retry_due index, rebuild before retrying';
    END IF;
END $$;
