ALTER TABLE pending ADD COLUMN claim_token bigint;
ALTER TABLE torrents ADD COLUMN seeders_measured_at timestamptz;
-- Historical timestamps also include scheduling and announcements. Leave
-- existing estimates undated until an aware scrape measures them again.
DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'dc4_crawler') THEN
        GRANT UPDATE (seeders_measured_at) ON torrents TO dc4_crawler;
    END IF;
END
$$;
