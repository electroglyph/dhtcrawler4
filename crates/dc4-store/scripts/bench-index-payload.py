#!/usr/bin/env python3
"""Run on Linux with PostgreSQL 18, psycopg 3 and the baseline git object.

Only a private socket and throwaway databases are used. Results are PostgreSQL
backend CPU, excluding fixture construction and verification. Both variants
consume the same input with the same page checkpoint sequence.
"""

import json
import random
import statistics
import subprocess
import time
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

import psycopg

STORE = Path(__file__).resolve().parents[1]
BASE = "003af17a802c85d918148b0e482cde821b0e1308"
SIZE = "octet_length(t.name)::bigint + octet_length(t.files::text)"
LIMIT = 64 * 1024 * 1024
# Aggregate production sample. Count, mean serialized bytes, mean file count,
# maximum bytes, and rows with one sighting. No catalog content is copied.
BUCKETS = [
    (525, 74, 1, 99, 87),
    (936, 198, 3, 499, 142),
    (303, 1004, 16, 1995, 40),
    (150, 4441, 62, 9857, 28),
    (51, 23200, 316, 48807, 5),
    (29, 98616, 2306, 184101, 5),
    (6, 324377, 2119, 450345, 1),
]


def source(path):
    return subprocess.check_output(
        ["git", "show", BASE + ":crates/dc4-store/" + path], cwd=STORE, text=True
    )


def changes(body):
    sql = body.split("const CHANGES_SQL: &str = concat!(", 1)[1].split("\n);", 1)[0]
    return "".join(sql.split('"')[1::2]).removeprefix("\\\n").replace("\\\\", "\\")


ORIGINAL = changes(source("src/indexer.rs"))
OBSERVE = (
    source("src/crawler.rs")
    .split('const OBSERVE_KNOWN_SQL: &str = "', 1)[1]
    .split('";', 1)[0]
    .removeprefix("\\\n")
)


@contextmanager
def cluster():
    with TemporaryDirectory(dir=Path.home()) as data, TemporaryDirectory() as sock:
        subprocess.run(
            ["initdb", "-D", data, "--no-locale", "-E", "UTF8", "-A", "trust"],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        opts = (
            f"-k {sock} -h '' -c shared_preload_libraries=pg_stat_statements "
            "-c max_parallel_workers_per_gather=0 -c shared_buffers=256MB "
            "-c autovacuum=off -c track_io_timing=on"
        )
        ctl = ["pg_ctl", "-D", data, "-w"]
        subprocess.run(
            ctl + ["-l", data + "/pg.log", "-o", opts, "start"],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        try:
            yield lambda db: psycopg.connect(
                host=sock, dbname=db, port=5432, autocommit=True, prepare_threshold=None
            )
        finally:
            subprocess.run(ctl + ["stop"], check=True, stdout=subprocess.DEVNULL)


def fixture(c):
    for migration in sorted((STORE / "migrations").glob("*.sql")):
        if int(migration.name.split("_")[0]) <= 20260901000015:
            c.execute(source("migrations/" + migration.name))
    c.execute("CREATE EXTENSION pg_stat_statements")
    c.execute(
        "CREATE TABLE inputs (i int, key bytea, n int, payload jsonb, fresh boolean)"
    )
    rng = random.Random(417)
    rows = []
    for count, mean, files, peak, singles in BUCKETS:
        # Weighted incidence of first sightings, scaled to observed insert rate.
        for j in range(count):
            target = peak if not j else round((count * mean - peak) / (count - 1))
            n = min(files, 2000)
            path_len, extra = divmod(target - 2 - n * len('{"p": "", "s": 1}, ') + 2, n)
            assert path_len >= 1
            payload = [
                {
                    "p": rng.randbytes((path_len + 2) // 2).hex()[
                        : path_len + (k < extra)
                    ],
                    "s": 1,
                }
                for k in range(n)
            ]
            rows.append((files, json.dumps(payload), j < singles))
    rng.shuffle(rows)
    fresh = set(rng.sample([i for i, r in enumerate(rows) if r[2]], 215))
    with c.cursor().copy("COPY inputs FROM STDIN") as copy:
        for i, (n, payload, _) in enumerate(rows):
            copy.write_row((i, i.to_bytes(20, "big"), n, payload, i in fresh))
    c.execute(INSERT + " WHERE NOT fresh ORDER BY i")
    c.execute("VACUUM ANALYZE torrents")
    c.execute("ANALYZE inputs")


INSERT = """
INSERT INTO torrents(dht_key,name,total_size,file_count,files,files_truncated,
                     piece_length,first_seen_at,last_seen_at,seen_count,change_seq)
SELECT key, 'sample ' || i, n, n, payload, n > 2000, 1024,
       '2026-01-01', '2026-01-01', CASE WHEN fresh THEN 1 ELSE 31 END, nextval('change_seq')
FROM inputs"""


def candidate(c):
    migration = STORE / "migrations/20260901000018_feed_bytes.sql"
    c.execute(migration.read_text())
    current = changes((STORE / "src/indexer.rs").read_text())
    assert current == ORIGINAL.replace(SIZE, "t.feed_bytes")
    return current


def measured(c, action):
    c.execute("SELECT pg_stat_statements_reset()")
    clock = Path(f"/proc/{c.info.backend_pid}/schedstat")
    start = int(clock.read_text().split()[0])
    t = time.perf_counter_ns()
    action()
    elapsed = time.perf_counter_ns() - t
    cpu = int(clock.read_text().split()[0]) - start
    values = c.execute("""
        SELECT sum(calls),sum(rows),sum(shared_blks_hit+shared_blks_read),sum(wal_bytes)
        FROM pg_stat_statements WHERE query NOT LIKE 'SELECT pg_stat_statements_reset%%'
    """).fetchone()
    return dict(
        cpu_ms=cpu / 1e6,
        wall_ms=elapsed / 1e6,
        **dict(zip(("calls", "rows", "buffers", "wal_bytes"), map(int, values))),
    )


def write(c):
    c.execute(INSERT + " WHERE fresh ORDER BY i")
    # Replay the observed popularity-to-insert ratio. Each existing row crosses
    # one power-of-two boundary and subsequent sightings leave change_seq alone.
    for _ in range(17):
        c.execute("EXECUTE observe(1785)")
    c.execute("EXECUTE observe(900)")


def pages(c, after, upto, catalog=False, limit=1000, budget=LIMIT, wire=None):
    out = []
    while after < upto:
        with c.transaction():
            c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            if not catalog:
                assert (
                    c.execute("SELECT replay_floor FROM storage_state").fetchone()[0]
                    <= after
                )
            sql = f"EXECUTE feed({after},{upto},{limit},{budget},{catalog})"
            cur = c.execute(sql, binary=True)
            rows = cur.fetchall()
            if wire is not None:
                result = cur.pgresult
                assert all(result.fformat(j) == 1 for j in range(result.nfields))
                wire.append(
                    tuple(
                        tuple(result.get_value(i, j) for j in range(result.nfields))
                        for i in range(result.ntuples)
                    )
                )
        if not rows:
            break
        assert len(rows) <= limit and after < rows[-1][1] <= upto
        after = rows[-1][1]
        out.append((after, rows))
    return out


def mutate(c):
    c.execute("""
        UPDATE torrents SET name='Été', change_seq=nextval('change_seq') WHERE id=1;
        UPDATE torrents SET files='[{"p":"z"},{"p":"a"}]', change_seq=nextval('change_seq') WHERE id=2;
        UPDATE torrents SET files='[]', name='', deleted_at='2026-01-02',
            change_seq=nextval('change_seq') WHERE id=3;
        WITH gone AS (DELETE FROM torrents WHERE id=3 RETURNING id)
        INSERT INTO purged_torrents(torrent_id,purged_seq) SELECT id,nextval('change_seq') FROM gone;
        UPDATE torrents SET files='[]', name='', deleted_at='2026-01-02',
            change_seq=nextval('change_seq') WHERE id=4;
    """)


def equivalent(c, low, high, stored):
    # Compare PostgreSQL binary rows and checkpoint boundaries, including an
    # oversized first item, tombstone, purge, UTF-8 name change and path order.
    assert c.execute(f"SELECT bool_and(feed_bytes={SIZE}) FROM torrents t").fetchone()[
        0
    ]
    for catalog in (True, False):
        for start, budget in [(low, LIMIT), (low, 65536), (high, 1)]:
            results = []
            wires = []
            for stmt in [ORIGINAL, stored]:
                c.execute("DEALLOCATE feed")
                c.execute("PREPARE feed(bigint,bigint,bigint,bigint,bool) AS " + stmt)
                wires.append([])
                results.append(
                    pages(c, start, high + 5, catalog, 1000, budget, wires[-1])
                )
            assert wires[0] == wires[1]
            assert results[0] == results[1]
            if start == high:
                assert sum(len(rows) for _, rows in results[0]) == (2 if catalog else 4)
                assert [len(rows) for _, rows in results[0]] == (
                    [1, 1] if catalog else [1, 1, 2]
                )
                assert results[0][1][1][0][6] == "z\na"


def run(c, cached):
    sql = ORIGINAL
    m = {"cached": cached}
    if cached:

        def upgrade():
            nonlocal sql
            sql = candidate(c)

        m["backfill"] = measured(c, upgrade)
    # Both variants begin from the same compact layout, then churn in place.
    c.execute("VACUUM FULL ANALYZE torrents")
    c.execute("CREATE EXTENSION pg_buffercache")
    c.execute("PREPARE feed(bigint,bigint,bigint,bigint,bool) AS " + sql)
    # Array construction is identical across both copies.
    observe = OBSERVE.replace(
        "$1::bytea[]",
        "ARRAY(SELECT key FROM inputs WHERE NOT fresh ORDER BY i LIMIT $1)",
    )
    observe = observe.replace("$2::bigint[]", "array_fill(1::bigint, ARRAY[$1])")
    c.execute("PREPARE observe(int) AS " + observe)
    c.execute("CHECKPOINT")
    lo = c.execute("SELECT last_value FROM change_seq").fetchone()[0]
    # Evict only from the isolated cluster's PostgreSQL buffer pool.
    # This leaves Linux page cache alone.
    c.execute("SELECT pg_buffercache_evict_relation('torrents'::regclass)")
    m["cold"] = measured(c, lambda: pages(c, 0, lo))
    m["write"] = measured(c, lambda: write(c))
    hi = c.execute("SELECT last_value FROM change_seq").fetchone()[0]
    assert hi - lo == 2000
    result = pages(c, lo, hi)
    assert sum(len(r) for _, r in result) == 2000
    m["read"] = measured(c, lambda: pages(c, lo, hi))
    m["mutate"] = measured(c, lambda: mutate(c))
    m["total_cpu_ms"] = sum(m[phase]["cpu_ms"] for phase in ("read", "write", "mutate"))
    m["storage"] = c.execute("SELECT pg_total_relation_size('torrents')").fetchone()[0]
    if cached:
        equivalent(c, lo, hi, sql)
    return m


with cluster() as connect, connect("postgres") as admin:
    admin.execute("CREATE DATABASE seed")
    with connect("seed") as seed:
        fixture(seed)
        print(
            seed.execute(
                "SELECT count(*),sum(octet_length(payload::text)) FROM inputs"
            ).fetchone()
        )
    runs = []
    for use_cache in (False, True, True, False) * 4:
        admin.execute("CREATE DATABASE replay TEMPLATE seed")
        with connect("replay") as test:
            result = run(test, use_cache)
            print(json.dumps(result), flush=True)
            runs.append(result)
        admin.execute("DROP DATABASE replay")
    for cached in [False, True]:
        group = [r for r in runs if r["cached"] == cached]
        print(
            "cached",
            cached,
            "median combined CPU ms",
            statistics.median(r["total_cpu_ms"] for r in group),
        )
