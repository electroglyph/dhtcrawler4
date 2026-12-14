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
COMMIT;
SQL
for role in crawl index web; do
  docker compose exec -T db bash -c '
    exec 3<>/dev/tcp/"$1"/9100 || exit 1
    printf "GET /metrics HTTP/1.0\r\nHost: %s\r\n\r\n" "$1" >&3
    grep -E "^dc4_(storage_free_bytes|fetch_total|fetch_lookups_total|hint_(dials|metadata)_total|index_lag|http_requests_total.*healthz|search_cache_(hits|misses)_total|dht_packets_dropped_total.*throttled_spacing)" <&3
  ' bash "$role"
done
