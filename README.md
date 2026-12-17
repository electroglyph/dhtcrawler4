# dhtcrawler4

A **BitTorrent DHT search engine**, written in Rust.

It joins Mainline DHT as a well-behaved node (BEP 5/32/42/43/51), discovers torrents with `sample_infohashes`, fetches metadata directly from peers (BEP 9/10, v1/v2/hybrid) with infohash verification, stores it in PostgreSQL, and serves multilingual search (embedded Tantivy, no JavaScript).

dhtcrawler4 forks [dhtcrawler3](https://github.com/poonasor/dhtcrawler3), a
Rust rewrite of Kevin Lynx's dhtcrawler2.

- [Docker Compose on Ubuntu](#running-a-server-on-ubuntu)
- [Native install on Ubuntu](#running-a-server-on-ubuntu-without-docker)
- [Updating the running server](#updating-the-running-server)
- [Low disk space cleanup](#low-disk-space-cleanup)
- [Troubleshooting](#troubleshooting)

## Highlights

- BEP 33 seeder estimates in search. The seeder sort ranks within each page.
- Concurrent DHT identities, batched metadata writes, and optional UDP
  tracker lookups.
- Automatic [low disk space cleanup](#low-disk-space-cleanup) for older
  torrents with repeated evidence of zero seeders.
- A JavaScript-free search UI and a JSON search API with a shared cache.

The fork removed the upstream reporting and moderation tools. See the
[changelog](CHANGELOG.md) for release history.

## Running a server on Ubuntu without Docker

The native setup assumes Ubuntu 24.04 with a public IPv4 address. Install
PostgreSQL and run the crawler, indexer, and web roles as systemd services.
Add the [native sampler](#native-sampler) for automatic cleanup. Plan for
database and index growth, and allow inbound UDP 6881–6883 for the default
three DHT identities.

### 1. Service user and directories

Everything runs as an unprivileged system user. Config lives in
`/etc/dhtcrawler4`, passwords in a `0700` subdirectory only that user can
read, state in `/var/lib/dhtcrawler4`:

```sh
sudo useradd -r -m -s /usr/sbin/nologin dhtcrawler4
sudo install -d -m 0755 -o root -g root /etc/dhtcrawler4
sudo install -d -m 0700 -o dhtcrawler4 -g dhtcrawler4 /etc/dhtcrawler4/secrets
sudo install -d -m 0755 -o dhtcrawler4 -g dhtcrawler4 /var/lib/dhtcrawler4
sudo install -d -m 0755 -o dhtcrawler4 -g dhtcrawler4 /var/lib/dhtcrawler4/index
```

Generate the four role passwords (there is no superuser password to manage —
superuser access stays peer-authenticated, step 3 — one line each, no
trailing-newline issues since `read_password_file` tolerates exactly one):

```sh
for name in dc4_owner_password dc4_crawler_password dc4_indexer_password dc4_web_password; do
  head -c 60 /dev/urandom | base64 -w 0 | sudo tee /etc/dhtcrawler4/secrets/$name > /dev/null
done
sudo chown dhtcrawler4:dhtcrawler4 /etc/dhtcrawler4/secrets/*
sudo chmod 0600 /etc/dhtcrawler4/secrets/*
```

Keep a secure copy of the passwords for restoring service credentials.

### 2. PostgreSQL 18

The schema needs PostgreSQL 14+ features (newest used: SQL-standard function
bodies and `lz4` column compression, which degrades gracefully), so Ubuntu's
stock PostgreSQL 16 would almost certainly work — but CI and the Docker image
run 18.6, so install 18 from the official PGDG repo to match exactly what is
tested:

```sh
sudo apt-get update
sudo apt-get install -y postgresql-common
sudo /usr/share/postgresql-common/pgdg/apt.postgresql.org.sh -y
sudo apt-get install -y postgresql-18
sudo pg_lsclusters   # 18/main should be online
```

The service roles connect over TCP with `scram-sha-256`, which is the PGDG
default — confirm `/etc/postgresql/18/main/pg_hba.conf` contains:

```
host    all    all    127.0.0.1/32    scram-sha-256
```

### 3. Roles and database

`deploy/postgres/init/10-roles.sh` creates the `dc4` database and the four
least-privilege roles (`dc4_owner` for migrations, one service role each for
crawl/index/web, with connection limits and idle-transaction timeouts). It
runs unchanged outside Docker, but `psql` reads the secret files client-side,
so run it as the `postgres` OS user with throwaway copies it can read:

```sh
cd dhtcrawler4   # your checkout
sudo install -d -m 0700 -o postgres -g postgres /tmp/dc4sec
sudo install -m 0600 -o postgres -g postgres /etc/dhtcrawler4/secrets/* /tmp/dc4sec/
sudo -u postgres env \
  DC4_OWNER_PASSWORD_FILE=/tmp/dc4sec/dc4_owner_password \
  DC4_CRAWLER_PASSWORD_FILE=/tmp/dc4sec/dc4_crawler_password \
  DC4_INDEXER_PASSWORD_FILE=/tmp/dc4sec/dc4_indexer_password \
  DC4_WEB_PASSWORD_FILE=/tmp/dc4sec/dc4_web_password \
  bash deploy/postgres/init/10-roles.sh
sudo rm -rf /tmp/dc4sec
```

Superuser access stays peer-authenticated (`sudo -u postgres psql`), which
needs no password; the service roles use their passwords over TCP.

### 4. Build and install the binary

Only Rust is needed — the Postgres driver is pure Rust, so no `libpq` or
OpenSSL headers; `build-essential` is just for the linker:

```sh
sudo apt-get install -y build-essential git curl
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
source "$HOME/.cargo/env"
git clone https://github.com/electroglyph/dhtcrawler4
cd dhtcrawler4
cargo build --release --locked -p dhtcrawler4   # toolchain 1.99.0 auto-installs
sudo install -m 0755 target/release/dhtcrawler4 /usr/local/bin/dhtcrawler4
```

### 5. Configure

Copy the documented example config and point it at the local database:

```sh
sudo install -m 0644 -o root -g root deploy/config/dhtcrawler4.toml /etc/dhtcrawler4/dhtcrawler4.toml
sudoedit /etc/dhtcrawler4/dhtcrawler4.toml
```

Change in `[database]`: `host = "127.0.0.1"` (leave port 5432, name `dc4`).
On a server, also raise `max_connections`: it sizes each role's database
pool and the default 8 is lean for 4096 fetch workers (the Docker deployment
runs crawl at 48 via `DC4_DATABASE__MAX_CONNECTIONS`). Keep the sum across
roles comfortably under PostgreSQL's own `max_connections` — the stock
default of 100 leaves little headroom once you raise the crawl pool (the
Docker deployment sets 200).
The per-role users and password files come from the environment in each
systemd unit (step 6), so one file serves all roles. Leave `hsts = false`
(the default) unless you terminate TLS in front of the site. The `[crawl]`
`state_dir` and `[index]` `path` defaults already match the directories from
step 1. One key has no usable default: the example ships
`trusted_proxies = []`, which only warns on loopback but is rejected when
the site listens on a real interface (as it does here on port 80) — the
unit below supplies it via `DC4_WEB__TRUSTED_PROXIES` instead, so the file
can keep the empty default.

Validate (prints the config back without secrets, plus warnings):

```sh
sudo -u dhtcrawler4 dhtcrawler4 --config /etc/dhtcrawler4/dhtcrawler4.toml check-config
```

Then apply the migrations as the owner:

```sh
sudo -u dhtcrawler4 env \
  DC4_DATABASE__USER=dc4_owner \
  DC4_DATABASE__PASSWORD_FILE=/etc/dhtcrawler4/secrets/dc4_owner_password \
  dhtcrawler4 --config /etc/dhtcrawler4/dhtcrawler4.toml migrate
```

For automatic cleanup on a native install, also configure the
[storage sampler](#native-sampler). Without a sampler, the crawler can
serve the catalog and collect liveness evidence while automatic purges
remain suspended.

### 6. systemd units

Three role services plus the migration as a oneshot. The units mirror the
Compose hardening (no new privileges, read-only system, private `/tmp`) and
memory limits; `TimeoutStopSec=70` on the crawler because shutdown waits for
in-flight fetches.

`/etc/systemd/system/dhtcrawler4-migrate.service`:

```ini
[Unit]
Description=dhtcrawler4 database migrations (oneshot)

[Service]
Type=oneshot
User=dhtcrawler4
Group=dhtcrawler4
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true
Environment=DC4_DATABASE__USER=dc4_owner
Environment=DC4_DATABASE__PASSWORD_FILE=/etc/dhtcrawler4/secrets/dc4_owner_password
ExecStart=/usr/local/bin/dhtcrawler4 --config /etc/dhtcrawler4/dhtcrawler4.toml migrate
```

`/etc/systemd/system/dhtcrawler4-crawl.service`:

```ini
[Unit]
Description=dhtcrawler4 DHT crawler
After=network-online.target postgresql@18-main.service dhtcrawler4-migrate.service
Wants=network-online.target postgresql@18-main.service

[Service]
Type=exec
User=dhtcrawler4
Group=dhtcrawler4
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true
ReadWritePaths=/var/lib/dhtcrawler4
MemoryMax=2G
Environment=DC4_DATABASE__USER=dc4_crawler
Environment=DC4_DATABASE__PASSWORD_FILE=/etc/dhtcrawler4/secrets/dc4_crawler_password
Environment=DC4_LOG__FORMAT=json
ExecStart=/usr/local/bin/dhtcrawler4 --config /etc/dhtcrawler4/dhtcrawler4.toml crawl
TimeoutStopSec=70
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
```

`/etc/systemd/system/dhtcrawler4-index.service` — same, with
`MemoryMax=1G`, `DC4_DATABASE__USER=dc4_indexer`,
`DC4_DATABASE__MAX_CONNECTIONS=4`, the indexer password file, and `index`
as the command.

`/etc/systemd/system/dhtcrawler4-web.service` — same, with `MemoryMax=512M`,
`DC4_DATABASE__USER=dc4_web`, the web password file, the bind privilege for
port 80 (everything still runs as the unprivileged user — no root, no
`setcap` on the binary, which would be wiped by every rebuild), and these
(they override the TOML, so the file can keep defaults):

```ini
AmbientCapabilities=CAP_NET_BIND_SERVICE
Environment=DC4_WEB__LISTEN=0.0.0.0:80
Environment=DC4_WEB__TRUSTED_PROXIES=127.0.0.1
```

Enable and start (migrations were already applied by hand in step 5):

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now dhtcrawler4-crawl dhtcrawler4-index dhtcrawler4-web
systemctl status dhtcrawler4-crawl dhtcrawler4-index dhtcrawler4-web
curl -s http://127.0.0.1/healthz
```

Unlike Compose nothing health-gates the startup order — the units start after
Postgres is *started*, not *ready*. `Restart=on-failure` covers a crash, and
the web role keeps serving stale stats rather than dying if the first stats
load fails, but after a reboot glance at `journalctl -u dhtcrawler4-web` to
confirm it connected.

### 7. Firewall, TLS, and everything after

See the [firewall rules](#3-open-the-firewall) and
[initial crawl expectations](#6-initial-crawl-and-indexing) below.
To use [Caddy for HTTPS](#5-https-via-caddy-optional), set the native web
unit's `DC4_WEB__LISTEN` to `127.0.0.1:8080` and remove
`AmbientCapabilities=CAP_NET_BIND_SERVICE`. Set HSTS and proxy trust in
the web unit's environment, using `127.0.0.1` as the trusted proxy.

```sh
journalctl -u dhtcrawler4-crawl -f          # JSON logs; queries never logged
systemctl restart dhtcrawler4-web
```

- **Metrics:** each role listens on `127.0.0.1:9100` per `[metrics]`
  (localhost only — scrape over an SSH tunnel, never publish the port).
- **Totals:** `sudo -u dhtcrawler4` with the *owner* role's `DC4_DATABASE__*`
  env (the web role cannot read the pending queue) plus
  `dhtcrawler4 --config /etc/dhtcrawler4/dhtcrawler4.toml stats`.
- **Rebuild the search index:** `systemctl stop dhtcrawler4-index`, then run
  `index --rebuild` as the service user with the indexer's env, then start
  it again.
- **Upgrade:** `git pull`, rebuild, `install` the binary, run the migrate
  unit (`systemctl start dhtcrawler4-migrate`), restart the roles and any
  configured sampler. For the first 0.9 upgrade, follow the
  [migration 14 startup order](#upgrade-from-08x-to-09-docker).
- **Back up:** `sudo -u postgres pg_dump dc4` (peer auth, no password
  needed) plus `/etc/dhtcrawler4/secrets/`. `/var/lib/dhtcrawler4/index`
  and DHT state are disposable — the index rebuilds from the database.

## Running a server on Ubuntu

The fastest deployment is Docker Compose on Ubuntu 24.04: PostgreSQL plus
three `dhtcrawler4` roles (crawl, index, web) on isolated networks. The site
serves plain HTTP on localhost `127.0.0.1:8080` by default; put Caddy on the
host for public HTTPS (step 5). Everything below assumes a fresh Ubuntu 24.04
machine with a public IPv4 address (IPv6 optional but recommended) and a DNS
name pointing at it, e.g. `search.example.org`.

### 0. Size the machine

Docker Compose sets these container memory limits:

| Service    | RAM   | Disk                   |
| ---------- | ----- | ---------------------- |
| crawl      | 6 GiB | a few MiB of DHT state |
| index      | 2 GiB | grows with the corpus  |
| web        | 3 GiB | shares the index       |
| PostgreSQL | 3 GiB | grows with the corpus  |

These limits total 14 GiB. Size the host for the services' combined memory
usage under load and leave room for the OS and Docker. The web limit includes
the file cache for the search index. Disk: tens of GiB to start; the database
and the search index grow as torrents are discovered, so leave room (100+ GiB
is comfortable). Three UDP ports must be reachable from the internet by default: **6881-6883** (one per `crawl.identities`, default 3).

### 1. Install Docker

```sh
sudo apt-get update
sudo apt-get install -y ca-certificates curl gnupg git
sudo install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg \
  | sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] \
  https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo "$VERSION_CODENAME") stable" \
  | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin
sudo usermod -aG docker "$USER"
# Log out and back in so the docker group applies.
```

The compose network `egress` has `enable_ipv6: true` (the DHT runs over IPv4
and IPv6, BEP 32), which needs Docker Engine 27+ and an IPv6-enabled daemon.
If the host has no IPv6, delete that one line from
`deploy/docker-compose.yml` to run IPv4-only; the crawler also disables its
IPv6 socket automatically (with a warning) when there is no global IPv6
address.

### 2. Check out the source and create secrets

```sh
git clone https://github.com/electroglyph/dhtcrawler4
cd dhtcrawler4
./scripts/gen-secrets.sh
```

This writes five random 40-character passwords to `deploy/secrets/` (one for
the Postgres superuser, one for each of the `dc4_owner`, `dc4_crawler`,
`dc4_indexer`, `dc4_web` roles). The directory is mode 0700 and ignored by
git. Re-running the script preserves existing files. Keep a secure copy
of the credentials with your recovery materials.

### 3. Open the firewall

Inspect the existing IPv4 firewall with
`sudo iptables -L INPUT -n --line-numbers`. On a fresh chain, apply these
rules in order so SSH remains reachable before setting the default policy.

```sh
sudo iptables -A INPUT -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT
sudo iptables -A INPUT -i lo -j ACCEPT
sudo iptables -A INPUT -p tcp --dport 22 -j ACCEPT    # SSH: keep this
sudo iptables -A INPUT -p tcp --dport 80 -j ACCEPT    # web UI (only if Caddy publishes it; default web is localhost-only)
sudo iptables -A INPUT -p tcp --dport 443 -j ACCEPT   # only needed for HTTPS
sudo iptables -A INPUT -p udp --dport 6881:6883 -j ACCEPT  # DHT (one port per identity, default 3)
sudo iptables -P INPUT DROP
```

`-A` appends. If the chain already ends in a catch-all reject rule, insert
the needed allows before it. For example, with the reject at line 5:

```sh
sudo iptables -L INPUT -n --line-numbers -v
# want: ACCEPT 22, 80, 443, 6881:6883/udp all *before* any REJECT, policy DROP.
# If 80/443 sit after a REJECT, fix with (example: REJECT is line 5):
sudo iptables -I INPUT 5 -p tcp --dport 80 -j ACCEPT
sudo iptables -I INPUT 6 -p tcp --dport 443 -j ACCEPT
sudo iptables -I INPUT 7 -p udp --dport 6881:6883 -j ACCEPT
sudo iptables -L INPUT -n --line-numbers -v   # re-check order, delete stale duplicates
```

Cloud firewalls are separate from `iptables`: on OCI the VCN security list /
NSG must also allow ingress 80/443 (and 6881-6883/udp), otherwise opening
`iptables` alone still fails validation.

Make it survive reboots:

```sh
sudo apt-get install -y iptables-persistent
sudo netfilter-persistent save
```

Port 80 is intentionally public only when Caddy is in front (the default
web publish is localhost-only `127.0.0.1:8080`); the DHT ports 6881-6883
stay open. Everything else stays closed.
(Docker forwards published ports through its own chains, so the rules above
guard the host's own ports; container traffic is unaffected.)

### 4. Start everything

```sh
cd deploy
docker compose up -d --build
```

Startup order is enforced with health gates: `db` (Postgres 18 initialises
the data directory, creates the `dc4` database and the four roles via
`postgres/init/10-roles.sh`) → `migrate` (applies the SQL migrations in
`crates/dc4-store`) → `crawl`, `index`, `web`. The storage sampler starts
after PostgreSQL is healthy. The crawl role publishes
UDP 6881-6883 (one per identity, default 3); the web role publishes
localhost `127.0.0.1:8080` (put Caddy in front for public 80/443).

Check it came up:

```sh
docker compose ps
docker compose logs --tail=30 migrate   # should end with success, then exit
curl -s http://127.0.0.1:8080/healthz        # the HTTP stack answers
curl -s http://127.0.0.1:8080/ | head -c 300
```

`/healthz` means "the process answers HTTP". `/readyz` additionally means
"the database answers" — the web role serves it on the site port and every
role serves it on its metrics port 9100 (reachable only inside the backend
network). The compose healthchecks use exactly these (crawl/index poll the
metrics `/readyz`, web polls `/healthz`).

### 5. HTTPS via Caddy (optional)

Caddy listens on public ports 80 and 443 and forwards requests to the
Compose web service on `127.0.0.1:8080`. Run the commands below from the
repository root.

Install Caddy on the host:

```sh
sudo apt-get install -y debian-keyring debian-archive-keyring apt-transport-https
curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/gpg.key' \
  | sudo gpg --dearmor -o /usr/share/keyrings/caddy-stable-archive-keyring.gpg
curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/debian.deb.txt' \
  | sudo tee /etc/apt/sources.list.d/caddy-stable.list
sudo apt-get update
sudo apt-get install -y caddy
```

Copy `deploy/Caddyfile` to the system location with your domain in it, and
check it parses (the file has no access log on purpose — query text is part
of the URL, so logging requests would store visitors' IPs next to their
searches; do not add a `log` directive). For apex + www use one comma-separated
site line — Caddy obtains one certificate per name:

```sh
sed 's/search\.example\.org/your.domain, www.your.domain/' deploy/Caddyfile | sudo tee /etc/caddy/Caddyfile > /dev/null
sudo caddy validate --config /etc/caddy/Caddyfile --adapter caddyfile
# expect `Valid configuration`; the `Unnecessary header_up X-Forwarded-For`
# warning is expected — the line stays so a client-supplied header is
# replaced rather than appended.
```

The apt package already ships a systemd unit (`caddy.service`) that runs
Caddy as the unprivileged `caddy` user (it gets only the bind privilege for
ports 80/443), so there is no unit to write — just enable it:

```sh
sudo systemctl enable --now caddy
sudo systemctl reload caddy
systemctl status caddy --no-pager
journalctl -u caddy --since '5 min ago' --no-pager   # expect "certificate obtained successfully"
```

Point DNS at the server and allow inbound TCP 80 and 443 before requesting
certificates. Check HTTPS and the HTTP redirect before enabling HSTS.

```sh
curl -fsSI https://your.domain
curl -sI http://your.domain/
```

If certificate issuance fails, check the Caddy journal, DNS, and both the
host and cloud firewall rules. Once HTTPS works, set HSTS and proxy trust in
the web service's Compose override.

```yaml
# deploy/docker-compose.override.yml
services:
  web:
    environment:
      DC4_WEB__TRUSTED_PROXIES: "127.0.0.1, 172.30.80.0/24"
      DC4_WEB__HSTS: "true"
```

```sh
(cd deploy && docker compose up -d web)
curl -fsSI https://your.domain | grep -i strict-transport-security
```

Caddy stores its certificate and ACME state in `/var/lib/caddy`. After
editing the Caddyfile, validate it and reload Caddy.

### 6. Initial crawl and indexing

1. The crawl role bootstraps into Mainline DHT from the seed nodes in
   `[crawl].bootstrap`, then discovers infohashes with `sample_infohashes`.
2. Fetch workers download metadata directly from peers (BEP 9/10) and verify
   it against the infohash; verified rows land in PostgreSQL.
3. The index role polls the change feed every second and commits new
   search-index generations as rows arrive; the web role picks them up
   within about 5 s.
4. Home-page stats (`Torrents`, `Added today/yesterday`) refresh every 60 s.

Expect the first searchable torrents within minutes and a steadily growing
index over hours to days. The default crawl budget (`max_packets_per_sec =
6000`, `fetch_packets_per_sec = 6000` for fetch traversals
(`DC4_CRAWL__FETCH_PACKETS_PER_SEC`), 4096 fetch
workers) is sized for a server; lower it in
`deploy/config/dhtcrawler4.toml` on a home connection. Trap: setting
`fetch_packets_per_sec` (or any packet budget) to `"0"` means "treated as
one" (`TokenBucket::new`), strangling that path to 1 pkt/s — rollback is
revert + rebuild, never `"0"`.

### 7. Day-to-day operation

```sh
cd deploy
docker compose logs -f crawl          # JSON logs; query text never logged
docker compose logs -f web
docker compose ps                     # includes healthcheck status
```

- **Metrics:** each role exposes Prometheus metrics on port 9100 inside the
  container (the compose file publishes none of them — scrape via an SSH
  tunnel, e.g. `ssh -L 9100:localhost:9100 host`, never by publishing the
  port).
- **Database pool pressure:** `dc4_db_pool_size` vs `dc4_db_pool_idle` on the
  crawl role. Idle pinned near zero means the pool is saturated — raise
  `DC4_DATABASE__MAX_CONNECTIONS` (compose sets 48) and PostgreSQL's
  `max_connections` (compose sets 200) together, never just one side.
  Queue write churn is already tamed where it matters: the crawler commits
  asynchronously (`ALTER ROLE dc4_crawler SET synchronous_commit = off` in
  `deploy/postgres/init/10-roles.sh` — run it once by hand on an existing
  database, new installs get it automatically) and checkpoints are bigger
  (`checkpoint_timeout=900`, `max_wal_size=4GB` on the `db` command).
  Expect fewer fsyncs and checkpoints at equal fetch throughput, not
  proportionally fewer WAL bytes.
- **Totals:** `docker compose exec crawl stats` (the image bakes in the
  binary and config path, so only the subcommand is needed)
- **Config check (prints config without secrets):** same with
  `check-config`.
- **Rebuild the search index from scratch:** stop the index role first, then
  `docker compose run --rm index index --rebuild`.
- **Upgrade:** Follow the [0.9 migration order](#upgrade-from-08x-to-09-docker)
  when upgrading from 0.8.x. For routine rebuilds, use the
  [standard update](#standard-update-docker). The Tantivy index survives
  restarts on its volume.
- **Back up:** see [Database backups](#database-backups) for the PostgreSQL
  dump and deployment credentials. The index can rebuild from the database,
  and the crawler can bootstrap its DHT state again.
- **Stop everything:** `docker compose down`. Volumes survive; add `-v` only
  if you mean to wipe the database and index.

#### Multiple crawl replicas on one IP

Set `DC4_STORAGE__MODE=observe` or `off` on all replicas. Active cleanup
assumes a single crawler process because pending seeder announcements are
shared within that process.


- One replica per `r`: 8 replicas with distinct `dht_port` 6881-6888, distinct
  `state_dir`, `bep42_r` 0-7 (`DC4_CRAWL__BEP42_R`), same bootstrap, IP and DB.
- Stagger starts by ~30 s: each start fires a parallel `find_node` burst at the 4 routers.
- Shared-DB safety: concurrent `observe` batches lock rows (`SELECT FOR UPDATE`);
  pre-req is `concurrent_observes_do_not_lose_seen_counts` in `crates/dc4-store/src/tests.rs`.
- Budget: 8x packet budget (~12 MB/s at full reply rate), 8x RAM/sockets/DB pool.
- Start with 2-4 replicas, compare the `discovered` slope, then scale to 8.
- Default is `crawl.identities = 3` (1-8, `DC4_CRAWL__IDENTITIES`) in one
  process instead of N processes: ports `dht_port..dht_port+N-1`
  per family (default `6881-6883`), own routing table per identity,
  everything else shared. To change N, set the env, republish the port range,
  and open the same range on the firewall, then `up -d` (no rebuild for
  env/ports-only changes):
  ```yaml
  # deploy/docker-compose.override.yml — e.g. back to 1 identity
  services:
    crawl:
      environment:
        DC4_CRAWL__IDENTITIES: "1"
      ports: !override
        - "6881:6881/udp"
  ```
  ```sh
  # firewall must match the port range (example for default N=3)
  sudo iptables -I INPUT 7 -p udp --dport 6881:6883 -j ACCEPT
  sudo netfilter-persistent save
  cd deploy && docker compose up -d
  docker compose ps   # crawl shows 6881-6883->6881-6883/udp when N=3
  ```
  Start with the default 3; back to `1` plus a restart to roll back.
  Extra identities cost ~2-5 MB RAM each; abort past ~15 MB/identity.
  Outbound lookups route per family through the XOR-closest identity and fan
  out to the remaining identities when the closest finds nothing; a port
  already in use surfaces as a clear bind error at startup. `identities` is
  the port count (no separate `dht_port_count` knob): the derived range must
  fit in 16 bits and not overlap the metrics/web sockets.

## Updating the running server

Code changes (and the TOML baked into the image) take effect on a rebuild.
Database migrations run themselves; your data lives in volumes and is never
touched by a rebuild.

Every `docker compose` command in this section runs from `deploy/` — the
directory holding `docker-compose.yml`. The build context (`..`) and the
`./secrets` mounts only resolve from there, so `cd ~/dhtcrawler4/deploy`
first and stay there.

### Upgrade from 0.9.2 to 0.10.0 (Docker)

Back up PostgreSQL and check free space before upgrading. Migration 16
briefly blocks queue writes while it counts pending rows. Migration 18
writes a byte count to every existing torrent in batches of 512 rows.
Allow space for updated rows and PostgreSQL write-ahead logs. The migration
numbers intentionally skip 17. No configuration change or index rebuild
is required.

With the database running, build the shared image and stop the old services.
Run each command only after the preceding one succeeds.

```sh
docker compose build crawl
docker compose stop crawl index web
docker compose run --rm --no-deps migrate
docker compose up -d --no-build
docker compose ps
```

If the backfill stops, fix the reported error and repeat the migration
command before starting services. Completed batches survive a restart.
On native installations, stop the same services, run `dhtcrawler4 migrate`
as the database owner with the new binary, then restart the updated services.

The crawler compares its counters with the full queue once an hour.
Investigate a nonzero `dc4_queue_depth_drift` or a `queue depth drift` log
entry. The `dc4_failure_group_keys` histogram shows how many keys the writer
groups together. Compare verified fetches, CPU, queue age and database
latency over comparable 24-hour periods before changing concurrency.

### Upgrade daily statistics to migration 15 (Docker)

Stop all old crawler writers before applying migration 15. It keeps historical
counts in shard zero and exposes the original columns through the read-only
`stats_daily` view. Earlier crawlers cannot write to this view.

```sh
docker compose build crawl
docker compose stop crawl
docker compose run --rm --no-deps migrate
docker compose up -d --no-build
```

On hosts with a local override, check `DC4_CRAWL__FETCH_WORKERS` before
restarting. An explicit override takes precedence over the new 4096 default.
Search cache entries survive append-only index changes for up to 30 seconds
from insertion. Changed delete stamps or missing segments clear the cache.

For the optional Ubuntu host monitor, adapt the user and checkout path in
`dc4-stats.service`, then install both units from `deploy/`.

```sh
sudo install -m 644 dc4-stats.{service,timer} /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now dc4-stats.timer
sudo journalctl -u dc4-stats.service --since yesterday -o cat
```

Samples every 15 minutes include disk space, database size, CPU ticks,
lock waiters and cumulative process counters. Compare deltas across 24 hours,
splitting at restarts. Compare successful fetches per hour, spacing throttles,
and time spent waiting on statistics writes before increasing concurrency.
The optional `dc4-build-cache` service and timer use the same installation
steps to prune unused Docker build cache older than seven days each Sunday.

### Upgrade from 0.8.x to 0.9 (Docker)

After pulling the 0.9 source and reapplying any local configuration changes,
run from `deploy/`. Build first so a build failure leaves the current services
running. Stop the old crawler before applying migration 14, then start the
updated indexer and sampler before resuming crawling.

```sh
docker compose build
docker compose stop crawl index
docker compose up -d --no-build index storage-sampler
docker compose ps -a migrate index storage-sampler
docker compose logs --tail=30 migrate index storage-sampler
```

Once migration has exited successfully, the indexer is healthy, and the
sampler is running, start the remaining roles and check the web endpoint.

```sh
docker compose up -d --no-build crawl web
curl -fsS http://127.0.0.1:8080/healthz
```

On a native upgrade, stop the old crawler and indexer, apply the migration
as the database owner using the 0.9 binary, then start the updated indexer
and any configured sampler before starting the crawler.

### Upgrade a populated catalog to migration 19

Before the standard update, build the tombstone index online as the table
owner in the application database. Use a session outside a transaction.

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS torrents_tombstone_due
  ON torrents (deleted_at) WHERE deleted_at IS NOT NULL;
SELECT indisvalid, pg_get_indexdef(indexrelid)
  FROM pg_index WHERE indexrelid = 'torrents_tombstone_due'::regclass;
```

Verify the definition and that `indisvalid` is true. An interrupted concurrent
build may leave an invalid index. Rebuild it before running the migration.
Fresh installs create the index transactionally. On an existing installation
skipping the concurrent step can block writes during the scan.

### Fetch scheduling and monitoring

A positive tracker result lets an initially unmeasured key use the existing
live-key dial ceiling immediately. The lookup count, connection cap, per-host
spacing and five-minute first retry stay unchanged. The estimate label on
fetches and dials still describes what was known when the key was claimed.

The host monitor records queue age, admission sources, completed lookup
sends, search repeats and deadlocks. Repeated first claims are estimated from
a bounded 1/256 sample of process-local fingerprints. Lease recovery can also
repeat a first claim. Search repeat counters cover cache-enabled lookups of the
same key within 30 seconds subject to LRU eviction. Neither metric exports keys.

### Standard update (Docker)

```sh
cd ~/dhtcrawler4
git pull --ff-only
cd deploy
df -h /
docker compose up -d --build
```

What happens, in order: the image rebuilds from the new tree; `migrate`
runs (a no-op when the schema is current); `storage-sampler` starts after
PostgreSQL is healthy. `crawl`, `index` and `web`
recreate behind the same dependency gates as first install (each waits for
`migrate`, then starts together).
`pgdata`, `state` and `index` volumes survive — only containers restart, so
the web UI is down for seconds. Then verify:

```sh
docker compose ps                             # all healthy, migrate exited 0
docker compose logs --tail=5 migrate          # migrations applied (quiet when none pending)
docker compose logs --tail=20 crawl web
curl -s http://127.0.0.1:8080/healthz
```

If crawl is still `(unhealthy)` after ~10 minutes, or its logs repeat
`pool timed out while waiting for an open connection`, do not rebuild
again — see [Troubleshooting](#troubleshooting).

Rules of thumb for what needs a rebuild:

- **Code or `deploy/config/dhtcrawler4.toml` changed** → `--build` (the TOML
  is copied into the image).
- **Only `deploy/docker-compose.yml` env changed** (knobs, secrets
  rotation) → plain `docker compose up -d` recreates with the new
  environment, no build.
- **Only secrets rotated** → replace the files in `deploy/secrets/` and
  `up -d` (containers read them at startup).

Keep machine-specific settings in `deploy/docker-compose.override.yml`,
which Compose loads automatically and Git ignores. If you already have
local edits to tracked deployment files, save them before pulling and
move the settings you still need into the override. Config keys use the
environment form `DC4_<SECTION>__<KEY>`.

```yaml
# deploy/docker-compose.override.yml — your server's tuning, never committed
services:
  crawl:
    environment:
      DC4_CRAWL__FETCH_WORKERS: "768"
      DC4_CRAWL__MAX_PACKETS_PER_SEC: "3000"
```

### Database backups

Migrations are forward-only. A logical PostgreSQL backup can run while
services are online and can stream to another machine. Run this example
on the machine that will store the backup, adjusting the SSH host and
checkout path.

```sh
umask 077
ssh -T ubuntu@server 'sh -s' > dc4.dump <<'REMOTE'
cd ~/dhtcrawler4/deploy || exit 1
docker compose exec -T db sh -c '
  PGPASSWORD=$(cat /run/secrets/pg_superuser_password) \
    exec pg_dump -h 127.0.0.1 -U postgres -Fc dc4
'
REMOTE
```

After a successful dump, use `pg_restore --list dc4.dump` to check that
the archive's table of contents is readable. Keep a secure copy of
`deploy/secrets/` separately. For recovery, initialize
the database roles on a fresh PostgreSQL instance, restore into an empty
database, and rebuild the search index.

## Troubleshooting

Slow indexing, a full disk, or a role that won't turn healthy — start with
one command that collects everything worth looking at. Run it from
`~/dhtcrawler4/deploy` and keep the file it writes (`/tmp/dc4-diag.txt`);
paste it when asking for help, or hand it to an AI — it contains every
number the checks below reason about.

```sh
cd ~/dhtcrawler4/deploy
{
  echo '### docker ###'
  docker system df
  docker stats --no-stream
  docker compose ps
  echo '### disk ###'
  sudo sh -c 'du -sh /var/lib/docker/volumes/dhtcrawler4_*/_data'
  # If that path does not exist, the daemon uses another data root; use the
  # mountpoint it reports instead:
  # docker volume inspect dhtcrawler4_pgdata --format '{{.Mountpoint}}'
  echo '### database ###'
  docker compose exec -T db sh -c 'PGPASSWORD=$(cat /run/secrets/pg_superuser_password) psql -U postgres -d dc4 -c "SELECT * FROM stats_daily ORDER BY day DESC LIMIT 3;" -c "SELECT count(*) AS torrents FROM torrents;" -c "SELECT count(*) FILTER (WHERE NOT gave_up) AS queued, count(*) FILTER (WHERE gave_up) AS gave_up FROM pending;" -c "SELECT pg_size_pretty(pg_database_size(current_database())) AS db_size;" -c "SELECT relname, pg_size_pretty(pg_total_relation_size(relid)) AS size FROM pg_stat_user_tables ORDER BY pg_total_relation_size(relid) DESC LIMIT 6;" -c "SELECT now() - pg_postmaster_start_time() AS postmaster_uptime;"'

  echo '\di pending*' | docker compose exec -T db sh -c 'PGPASSWORD=$(cat /run/secrets/pg_superuser_password) psql -U postgres -d dc4'
  echo '### database settings (source shows where each is set) ###'
  docker compose exec -T db sh -c 'PGPASSWORD=$(cat /run/secrets/pg_superuser_password) psql -U postgres -d dc4 -c "SELECT name, setting, unit, source FROM pg_settings WHERE name IN ('"'"'synchronous_commit'"'"','"'"'checkpoint_timeout'"'"','"'"'max_wal_size'"'"','"'"'wal_writer_delay'"'"');" -c "SELECT rolname, unnest(rolconfig) AS setting FROM pg_roles WHERE rolname LIKE '"'"'dc4%'"'"';" -c "SELECT num_timed, num_requested, buffers_written, write_time, sync_time FROM pg_stat_checkpointer;" -c "SELECT wal_records, wal_fpi, pg_size_pretty(wal_bytes::bigint) AS wal_bytes FROM pg_stat_wal;"'
  echo '### queue churn (compare two diag files for rates) ###'
  docker compose exec -T db sh -c 'PGPASSWORD=$(cat /run/secrets/pg_superuser_password) psql -U postgres -d dc4 -c "SELECT relname, n_tup_ins, n_tup_upd, n_tup_hot_upd, n_dead_tup, last_autovacuum FROM pg_stat_user_tables WHERE relname IN ('"'"'pending'"'"','"'"'torrents'"'"');" -c "SELECT indexrelname, pg_size_pretty(pg_relation_size(indexrelid)) AS size, idx_scan, idx_tup_read FROM pg_stat_user_indexes WHERE relname = '"'"'pending'"'"';" -c "SELECT count(*) AS n, state, wait_event_type, wait_event, LEFT(query, 60) AS query FROM pg_stat_activity WHERE datname = current_database() GROUP BY 2, 3, 4, 5 ORDER BY 1 DESC LIMIT 8;"'
  echo '### queue age (dead queue vs junk discovery) ###'
  docker compose exec -T db sh -c 'PGPASSWORD=$(cat /run/secrets/pg_superuser_password) psql -U postgres -d dc4 -c "SELECT min(discovered_at) AS oldest, max(discovered_at) AS newest, avg(attempts) AS avg_attempts FROM pending WHERE NOT gave_up;" -c "SELECT attempts, count(*) FROM pending WHERE NOT gave_up GROUP BY 1 ORDER BY 1 LIMIT 10;" -c "SELECT count(*) FILTER (WHERE seeders_est IS NULL) AS null_est, count(*) FILTER (WHERE seeders_est = 0) AS dead_est, count(*) FILTER (WHERE seeders_est BETWEEN 1 AND 4) AS low_est, count(*) FILTER (WHERE seeders_est >= 5) AS high_est, count(*) AS queued FROM pending WHERE NOT gave_up;"'
  echo '### crawl logs (last 500 lines) ###'
  echo -n 'pool timed out: '
  docker compose logs --tail=500 crawl 2>/dev/null | grep -c 'pool timed out while waiting' || true
  echo -n 'claim failures: '
  docker compose logs --tail=500 crawl 2>/dev/null | grep -c 'claiming queue items failed' || true
  echo '### crawl metrics (all dc4_ series, present and future) ###'
  docker compose exec -T db bash -c 'exec 3<>/dev/tcp/crawl/9100 && printf "GET /metrics HTTP/1.0\r\nHost: crawl\r\n\r\n" >&3 && grep -E "^dc4_" <&3'
  echo '### index metrics ###'
  docker compose exec -T db bash -c 'exec 3<>/dev/tcp/index/9100 && printf "GET /metrics HTTP/1.0\r\nHost: index\r\n\r\n" >&3 && grep -E "^dc4_" <&3'
  echo '### web metrics ###'
  docker compose exec -T db bash -c 'exec 3<>/dev/tcp/web/9100 && printf "GET /metrics HTTP/1.0\r\nHost: web\r\n\r\n" >&3 && grep -E "^dc4_" <&3'
} 2>&1 | tee /tmp/dc4-diag.txt
```

Two things in there need explaining. The database lives in a container
with no published port, so the SQL goes through the `db` service with the
superuser password from the secrets file. The crawl container is
distroless (no shell, no curl), so the metrics are fetched by borrowing
the `db` container's shell to knock on `crawl:9100` over the internal
network. `sudo` is needed only for the `du` line: the shell must expand
the `*` as root, hence the quotes. Without Docker, the equivalents are
plain `psql`, `du` on the data/index directories, and
`curl localhost:9100/metrics`.

How to read the output:

- **A role unhealthy?** `docker compose ps` names it;
  `docker compose logs --tail=30 <role>` (JSON lines, query text never
  logged) usually names the cause: DB unreachable, bad TOML key, port
  already bound. `curl -s http://127.0.0.1:8080/healthz` checks the web role
  from the host.
- **Crawl logs full of `pool timed out`?** The DB cannot serve the pool:
  `dc4_db_pool_idle` pinned at zero confirms it, and the snippet's log
  counts say it outright. The `pg_stat_activity` grouping in the churn
  leg shows what the backends are doing right now: a wall of `active`
  on one query means fix the query/plan, not the knobs (historically the
  fetch claim missing its index — fixed by migration
  `000010_pending_claim`, which the `\di pending*` leg proves applied).
  `claim failures` must sit near zero — the single claimer is the only
  thing that claims, so any sustained count there is a database problem,
  not worker contention. `docker stats` decides size vs slowness: containers
  near their caps means the crawl budget outgrew the machine (lower
  `fetch_workers`/`max_connections` or grow the host); idle hardware with
  the pool pinned at zero is a slow query, not a small machine.
- **Disk filling up?** Use `df -h` for filesystem free space and
  `docker system df` for image and build-cache usage. Check the
  [storage metrics](#low-disk-space-cleanup) and sampler logs to see which
  mount is low and whether cleanup is active. Compare the PostgreSQL data
  directory with `pg_database_size` and inspect `pg_wal` separately if
  PostgreSQL accounts for most of the usage.
- **Nothing indexed after a night?** Compare `discovered` vs `fetched`
  vs `fetch_failed` in `stats_daily`, then `dc4_fetch_total`:
  `no_peers` dominating means lookups find nobody holding the keys
  (stale keys); `fetch_failed` dominating means peers exist but TCP
  connects/handshakes die (firewalled internet, or timeouts too tight).
  If `dc4_fetch_total` is missing entirely a while after a restart,
  workers have not finished a single key — the stall is upstream
  (pool, DB), not the DHT. The queue-age leg says which kind of slow:
  oldest `discovered_at` weeks old with attempts piled at max means a
  dead queue (fix admission/expiry, not fetch knobs); everything young
  with attempts near 0 means junk discovery, and `dc4_admitted_total` by
  `source` shows where it comes from.
- **Is the DHT side healthy?** `dc4_dht_good_nodes` in the hundreds with
  `dc4_dht_timeouts_total` a small fraction of `dc4_dht_samples_total` is fine
  (expect ~400 with default 3 identities vs ~150 with 1).
  `dc4_dht_queries_received_total` climbing (especially `get_peers`) proves
  inbound UDP 6881-6883 works — near zero means the internet cannot reach
  the node: fix the firewall/security group, no config knob compensates.
  All-zero `v6` lines just mean no working IPv6 (harmless). 25% of sampler picks probe known-live addresses directly (`sampler_live_share`, kill with `DC4_CRAWL__SAMPLER_LIVE_SHARE: "0"`); `dc4_dht_sampler_live_evicted_total` climbing fast means the ring is full of dead addrs.
- **Is the queue moving?** `dc4_claim_chan_depth` fluctuating under 256
  is healthy backpressure; pinned at 256 with `dc4_fetch_total` frozen means
  the workers are stuck, not the claimer. `dc4_claimed_total{live="true"}`
  climbing means live keys jump the queue; `live="false"` dominating a
  NULL-heavy queue means estimates never land. Per-bucket pay is
  `dc4_fetch_total{outcome="ok",est} / dc4_fetch_dials_total{est}` — expect
  `high` up, `null`/`dead` dials down (measured dials drop less than the
  62% budget cut: peerless keys cost ~0 either way). `dc4_purge_gave_up_total`
  climbing once per sweep proves the hourly corpse purge runs; flat at
  zero an hour after a restart means the sweep is not firing. While corpses
  pile up, `dc4_blocked_total{reason="queue_full"}` climbs — that stops once
  the purge catches depth below the cap. Announced-peer direct dials show as
  `dc4_hint_used_total{outcome="dialed"}`; `empty` dominating means the gap
  is upstream (adds, see `dc4_hint_added_total{source}` vs
  `dc4_blocked_total{reason="peer_address"}` filter drops), and traversal /
  tracker peers feeding retries show as `dc4_hint_added_total{source="traversal"}`
  / `{source="tracker"}` with a matching `dialed` on the retry.
  Hints expire after ten minutes, allowing for a five-minute retry delay.
  Compare `dc4_hint_metadata_total` with `dc4_hint_dials_total` to measure
  metadata returned by hinted peers. Track age via `dc4_hint_age_seconds`.
  Split `dc4_fetch_total` by `attempt` (first or retry) to measure retry yield.
  `dc4_fetch_lookups_total` separates empty replies, missing replies and
  peer results. Its throttled label indicates at least one local refusal
  during the traversal, which can coexist with successful responses.
  `dc4_lookup_duration_seconds{kind="fetch"}` p99 is
  the fetch-budget health signal. `dc4_fetch_stage_seconds{stage}` splits
  per-key worker time into `lookup`/`triage`/`dial`/`store`/`total` — the
  stage with the biggest p50 is where throughput work goes; `total` counts
  joined against `dc4_fetch_total` reveal the `key_deadline`-hit share
  (dropped keys record nothing). Tracker-sourced peers show as dials with no matching DHT lookup: `dc4_tracker_announces_total{outcome="ok"}` climbing with `dc4_tracker_peers_total` means the hybrid is paying; `no_live` means every server is dead (fetch stays DHT-only, safe). Kill instantly with `DC4_CRAWL__TRACKER_ENABLED: "false"` plus `up -d` (no rebuild); pin servers with `DC4_CRAWL__TRACKERS` if the public list misbehaves. Remaining tracker knobs: `tracker_list_url` (`DC4_CRAWL__TRACKER_LIST_URL`, default `""` = refresh off — the tree has no TLS client, so point it at a plain-`http://` mirror to enable; refresh every `tracker_list_refresh_secs`, 3600..=604800), `tracker_announces_per_key` (1..=8, default 2), `tracker_scrape_fanout` (1..=4, default 1), `tracker_packets_per_sec` (default 200; scrape flushes charge 2 packets/server = connect + scrape, announces 2/server), `tracker_timeout_secs` (default 3). Announces expose our IP per hash to tracker operators, same exposure class as DHT participation: `started`-only one-shots to a random subset per key (never the whole list; retries draw from unfloored servers first so one floored pick never blocks unfloored capacity), announces carry `left=1` (leecher — `0` would falsely claim seeder), per-(key,tracker) re-announce floors of `max(interval, 60s)`, liveness probes ~1 packet/server/hour, per-tracker series bounded (<= 32 servers). Implementation notes: one socket per pool (fewer FDs than one-per-tracker, same pipelining); first-seen tracker addresses start live optimistically and traffic/sweeps evict the dead (no blocking connect probe at startup). See the `dc4-tracker` crate docs for the full good-citizen subset.
- **Index and web alive?** `dc4_index_lag` near zero with `dc4_index_docs`
  tracking the torrent count means the indexer keeps up. The PostgreSQL
  crawler reports liveness outcomes through `dc4_scrape_total`. On web,
  `dc4_http_requests_total` climbing with cache hits well
  above misses is healthy; `dc4_rate_limited_total` climbing alone means
  clients hit the rate limit, not an outage.

## Low disk space cleanup

The Compose `storage-sampler` checks available bytes on the PostgreSQL data,
WAL, and search-index filesystems at startup, every five minutes while
healthy, and every minute near cleanup. With the defaults:

- Two distinct readings below 8 GiB on the PostgreSQL data filesystem start
  cleanup. Purge batches stop at 10 GiB. Intake restrictions lift after two
  distinct readings at or above 10 GiB on all monitored filesystems.
- Below the 3 GiB reserve on any monitored filesystem, the crawler pauses new
  queue growth and metadata claims and stops purging. A separate WAL or
  search-index filesystem below 8 GiB also pauses that intake. In active mode,
  the indexer suppresses new merges below the index reserve.
- A missing, invalid, or stale reading suspends deletion and preserves any
  existing intake pause. Check sampler logs and the crawler's
  `dc4_storage_sample_valid` and `dc4_storage_free_bytes{mount}` metrics.

Torrents must be at least 30 days old and have three qualifying empty DHT
seed-filter rounds at least 12 hours apart, followed by a fresh confirmation.
Peer or seeder activity can defer removal. Cleanup processes the strongest
zero evidence first. A positive observation can veto deletion through any
stored alias.

Cleanup attempts up to 100 rows per reading with a 5,000-row episode cap.
It reviews free bytes after each 1,000 committed removals and pauses if free
space has failed to increase. PostgreSQL can reuse the freed space internally
while the filesystem's available byte count stays flat. Track committed
removals with `dc4_storage_purged_total`.

Set `DC4_STORAGE__MIN_FREE_GIB` in the shell or `deploy/.env` to change the
8 GiB trigger. Compose also forwards `DC4_STORAGE__RECOVERY_MARGIN_GIB`,
`DC4_STORAGE__RESERVE_GIB`, `DC4_STORAGE__HEALTHY_POLL_SECS`,
`DC4_STORAGE__LOW_POLL_SECS`, and `DC4_STORAGE__MODE`. Apply environment changes
with `docker compose up -d`. Keep the reserve below the trigger and the
trigger plus recovery margin within the data filesystem's capacity. For other
storage settings, use the bundled [configuration file](deploy/config/dhtcrawler4.toml)
or a Compose environment override on the applicable services.

The default mode is `active`. Use `observe` to preview candidates in
`dc4_storage_would_purge_total` while leaving intake unrestricted, or `off`
to disable the free-space controller. Routine liveness checks continue in
both modes.

If the indexer rejects a checkpoint because delete history has expired,
[rebuild the index](#7-day-to-day-operation) when the index filesystem has
room for a replacement generation.

### Native sampler

Run this command as a persistent service using an account that can traverse
the actual PostgreSQL and index paths. The command needs no database
credentials. Create the parent directory of `storage.sample_file` before
starting it. The sampler needs write access there, and the crawler and indexer
need read access to the published file.

```sh
dhtcrawler4 --config /etc/dhtcrawler4/dhtcrawler4.toml storage-sample \
  --catalog /path/to/pgdata --index /var/lib/dhtcrawler4/index
```

Use the same sample-file path, thresholds, and poll intervals for all three
processes. Add `--wal /path/to/wal` if WAL lives on a separate filesystem.
The bundled Compose sampler assumes WAL shares the PostgreSQL data volume.
The sampler measures filesystem availability, so a separate quota or
tablespace needs its own monitoring.

## License

MIT. dhtcrawler4 follows the design of Kevin Lynx's dhtcrawler2, and his copyright notice is kept in [LICENSE.txt](LICENSE.txt).
