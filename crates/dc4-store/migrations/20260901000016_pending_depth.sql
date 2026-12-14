LOCK TABLE public.pending IN SHARE ROW EXCLUSIVE MODE;
CREATE TABLE public.pending_depth_shards (
    shard smallint PRIMARY KEY CHECK (shard BETWEEN 0 AND 255),
    delta bigint NOT NULL
);
INSERT INTO public.pending_depth_shards SELECT 0, count(*) FROM public.pending;

CREATE FUNCTION public.dc4_count_pending() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    n bigint;
BEGIN
    IF TG_OP = 'TRUNCATE' THEN
        DELETE FROM public.pending_depth_shards;
        RETURN NULL;
    END IF;
    SELECT count(*) INTO n FROM changed;
    IF n > 0 THEN
        INSERT INTO public.pending_depth_shards AS s (shard, delta)
        VALUES (pg_backend_pid() % 256, CASE WHEN TG_OP = 'DELETE' THEN -n ELSE n END)
        ON CONFLICT (shard) DO UPDATE SET delta = s.delta + EXCLUDED.delta;
    END IF;
    RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION public.dc4_count_pending() FROM PUBLIC;
CREATE TRIGGER pending_count_insert AFTER INSERT ON public.pending
    REFERENCING NEW TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION public.dc4_count_pending();
CREATE TRIGGER pending_count_delete AFTER DELETE ON public.pending
    REFERENCING OLD TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION public.dc4_count_pending();
CREATE TRIGGER pending_count_truncate AFTER TRUNCATE ON public.pending
    FOR EACH STATEMENT EXECUTE FUNCTION public.dc4_count_pending();
DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'dc4_crawler') THEN
        GRANT SELECT ON public.pending_depth_shards TO dc4_crawler;
    END IF;
END $$;
