#!/usr/bin/env bash
# Aggregate operational data only. Run from any directory on the Compose host.
set -euo pipefail
cd "$(dirname "$0")/../deploy"
date -u +%FT%TZ
df -B1 --output=target,avail /
head -1 /proc/stat
docker compose exec -T db sh -c '
  PGPASSWORD=$(cat /run/secrets/pg_superuser_password) psql -X -v ON_ERROR_STOP=1 -U postgres -d dc4 -At
' <<'SQL'
BEGIN READ ONLY;
SET LOCAL statement_timeout = '5s';
SELECT 'database_bytes', pg_database_size(current_database());
SELECT 'daily', day, discovered, fetched, fetch_failed FROM stats_daily ORDER BY day DESC LIMIT 2;
SELECT 'daily_lock_waiters', count(*) FROM pg_stat_activity
 WHERE wait_event_type = 'Lock' AND query LIKE 'INSERT INTO stats_daily%';
SELECT 'pending_age_seconds', attempts, count(*),
       extract(epoch FROM now() - min(discovered_at))::bigint
  FROM pending WHERE NOT gave_up GROUP BY attempts ORDER BY attempts;
SELECT 'deadlocks', deadlocks FROM pg_stat_database WHERE datname=current_database();
COMMIT;
SQL
for role in crawl index web; do
  docker compose exec -T db bash -c '
    exec 3<>/dev/tcp/"$1"/9100 || exit 1
    printf "GET /metrics HTTP/1.0\r\nHost: %s\r\n\r\n" "$1" >&3
    grep -E "^dc4_(storage_free_bytes|admitted_total|observed_total|first_claim_sample_total|blocked_total|queue_depth|claim_chan_depth|claimed_total|db_pool_|purge_.*_total|fetch_(total|lookups_total|dials_total|stage_seconds_(sum|count))|lookup_concurrency_limit|lookup_(sends|dispatch)_total|dht_(good_nodes|samples_total|sampler_|packets_(in|out)_total)|hint_(dials|metadata)_total|index_lag|http_requests_total.*healthz|search_(cache_(hits|misses)_total|recent_total|seconds_(sum|count))|dht_packets_dropped_total.*throttled_spacing)" <&3
  ' bash "$role" </dev/null
done
