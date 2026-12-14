-- no-transaction
-- SQLx must send this DO block as a single top-level statement. Committing
-- between batches releases row locks and makes interrupted upgrades resumable.
-- The old feed remains usable until this migration has finished.
DO $migration$
DECLARE
    cursor_id bigint := '-9223372036854775808';
    last_id bigint;
    verified boolean;
BEGIN
    ALTER TABLE public.torrents ADD COLUMN IF NOT EXISTS feed_bytes bigint;

    -- A popularity update need not decompress the path list. Only the owner
    -- may write feed_bytes directly. Service writers have column grants.
    CREATE OR REPLACE FUNCTION public.dc4_feed_bytes()
    RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    BEGIN
        NEW.feed_bytes := octet_length(NEW.name)::bigint + octet_length(NEW.files::text);
        RETURN NEW;
    END
    $fn$;
    REVOKE ALL ON FUNCTION public.dc4_feed_bytes() FROM PUBLIC;
    CREATE OR REPLACE TRIGGER torrents_feed_bytes
        BEFORE INSERT OR UPDATE OF name, files ON public.torrents
        FOR EACH ROW EXECUTE FUNCTION public.dc4_feed_bytes();
    COMMIT;

    -- Keyset walk. Never skip locked rows or advance past an unverified batch.
    -- New inserts and concurrent payload edits already run the trigger.
    LOOP
        WITH batch AS (
            SELECT id FROM public.torrents
            WHERE id >= cursor_id AND feed_bytes IS NULL
            ORDER BY id LIMIT 512 FOR UPDATE
        ), filled AS (
            UPDATE public.torrents t
               SET feed_bytes = octet_length(t.name)::bigint + octet_length(t.files::text)
              FROM batch b WHERE t.id = b.id
            RETURNING t.id, t.feed_bytes = octet_length(t.name)::bigint
                + octet_length(t.files::text) AS correct
        )
        SELECT max(id), bool_and(correct IS TRUE) INTO last_id, verified FROM filled;
        EXIT WHEN last_id IS NULL;
        IF verified IS NOT TRUE THEN
            RAISE EXCEPTION 'feed byte charge mismatch during backfill';
        END IF;
        cursor_id := last_id;
        COMMIT;
    END LOOP;

    -- Validate without holding the exclusive schema lock over a catalog scan.
    ALTER TABLE public.torrents DROP CONSTRAINT IF EXISTS torrents_feed_bytes_present,
        ADD CONSTRAINT torrents_feed_bytes_present CHECK (feed_bytes IS NOT NULL) NOT VALID;
    COMMIT;
    ALTER TABLE public.torrents VALIDATE CONSTRAINT torrents_feed_bytes_present;
    COMMIT;
    ALTER TABLE public.torrents ALTER COLUMN feed_bytes SET NOT NULL;
    ALTER TABLE public.torrents DROP CONSTRAINT torrents_feed_bytes_present;
END
$migration$;
