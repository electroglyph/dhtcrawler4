//! Isolated deterministic replay for fetch traversal capacity.
//! cargo test -p dc4-dht --release --lib capacity_replay -- --ignored --nocapture
//! Linux loopback only. No bootstrap, DNS, maintenance or external packets.
//! Run on a current-thread runtime so schedstat tracks only this test.
#![allow(clippy::indexing_slicing, clippy::unwrap_used, clippy::panic)]

use super::*;
use crate::{Dht, ScrapeReport};
use std::collections::HashMap;
use tokio::time::advance;

const DEADLINE: Duration = Duration::from_secs(6);
const WORKERS: u32 = 4096;
const IDENTITIES: u32 = 3;

struct Fixture {
    dht: Dht,
    // Local responder log. Keys never leave this test or appear in output.
    wire: Arc<Mutex<HashMap<DhtKey, Vec<SocketAddr>>>>,
    servers: Vec<JoinHandle<()>>,
}

impl Fixture {
    async fn new(nodes: u8, silent: bool) -> Self {
        let (sink, _events) = mpsc::channel(1);
        let inner = Arc::new(
            Inner::new(
                DhtConfig {
                    bind_v4: Some("127.0.0.1:0".parse().unwrap()),
                    bind_v6: None,
                    bootstrap: Vec::new(),
                    state_file: None,
                    allow_private_addrs: true,
                    sampler: false,
                    identities: IDENTITIES,
                    max_packets_per_sec: 6000,
                    fetch_packets_per_sec: 6000,
                    scrape_packets_per_sec: 100,
                    ..DhtConfig::default()
                },
                sink,
            )
            .await
            .unwrap(),
        );
        let wire = Arc::new(Mutex::new(HashMap::new()));
        let mut servers = vec![];
        for (index, sock) in inner.sockets.iter().enumerate() {
            let id = NodeId([index as u8 * 80; 20]);
            let own = inner.own();
            let mut state = lock(&sock.state);
            state.id = id;
            state.table = RoutingTable::new(
                id,
                Instant::now(),
                TableConfig {
                    family: sock.family,
                    questionable_after: inner.cfg.tuning.node_questionable_after,
                    policy: inner.policy,
                    own,
                },
            );
            lock(&inner.tasks).push(tokio::spawn(recv_loop(inner.clone(), sock.clone())));
        }
        for n in 1..=nodes {
            let socket = UdpSocket::bind(SocketAddr::from(([127, n, 0, 2], 0)))
                .await
                .unwrap();
            let addr = socket.local_addr().unwrap();
            let id = NodeId([n * 29; 20]);
            for sock in &inner.sockets {
                assert!(
                    lock(&sock.state)
                        .table
                        .on_response(id, addr, true, Instant::now())
                );
            }
            let log = wire.clone();
            servers.push(tokio::spawn(async move {
                let mut buf = [0u8; RECV_BUFFER_LEN];
                loop {
                    let (len, from) = socket.recv_from(&mut buf).await.unwrap();
                    assert!(from.ip().is_loopback());
                    let request = krpc::decode(&buf[..len]).unwrap();
                    let Body::Query(Query {
                        method:
                            Method::GetPeers {
                                info_hash,
                                scrape: true,
                            },
                        ..
                    }) = request.body
                    else {
                        panic!("unexpected traffic");
                    };
                    lock(&log)
                        .entry(info_hash)
                        .or_insert_with(Vec::new)
                        .push(from);
                    if silent {
                        continue;
                    }
                    let reply = Message {
                        tid: request.tid,
                        version: None,
                        ip: None,
                        read_only: false,
                        body: Body::Response(Response {
                            id,
                            // Empty answers exercise fallback to other identities.
                            values: (info_hash.0[0] % 7 != 0).then(|| vec![addr]),
                            ..Response::default()
                        }),
                    };
                    socket
                        .send_to(&krpc::encode(&reply).unwrap(), from)
                        .await
                        .unwrap();
                }
            }));
        }
        let dht = Dht {
            _stop_on_drop: Arc::new(inner.cancel.clone().drop_guard()),
            inner,
        };
        Self { dht, wire, servers }
    }

    async fn finish(self) {
        self.dht.shutdown().await;
        for server in self.servers {
            server.abort();
            assert!(server.await.unwrap_err().is_cancelled());
        }
    }

    async fn run(&self, n: u32, deadline: Duration, cancel: bool) -> Vec<ScrapeReport> {
        let dht = &self.dht;
        let jobs = join_all((0..n).map(|i| {
            let mut key = [i.wrapping_mul(73) as u8; 20];
            key[16..].copy_from_slice(&i.to_be_bytes());
            dht.scrape_fetch(DhtKey(key), deadline)
        }));
        tokio::pin!(jobs);
        let start = Instant::now();
        // Keep a task runnable while servicing loopback datagrams so the
        // virtual clock never jumps straight to the query deadline.
        loop {
            for _ in 0..32 {
                if let std::task::Poll::Ready(reports) = futures::poll!(&mut jobs) {
                    return reports;
                }
                tokio::task::yield_now().await;
            }
            if cancel {
                self.dht.inner.cancel.cancel();
            }
            advance(Duration::from_millis(100)).await;
            assert!(start.elapsed() <= deadline + Duration::from_millis(100));
        }
    }
}

fn cpu_ns() -> u64 {
    // Force scheduler accounting even for a sub-tick sample.
    std::thread::yield_now();
    std::fs::read_to_string("/proc/thread-self/schedstat")
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

#[tokio::test(start_paused = true)]
#[ignore = "linux loopback CPU benchmark"]
async fn capacity_replay() {
    for n in [1, 48, 128, WORKERS] {
        let f = Fixture::new(8, false).await;
        let start = cpu_ns();
        let results = f.run(n, DEADLINE, false).await;
        // A final sweep may return at its slow deadline while a datagram
        // accepted by the sender is still in the kernel's loopback queue.
        for _ in 0..128 {
            let stats = f.dht.stats();
            if stats.responses_received == stats.queries_sent.get_peers {
                break;
            }
            tokio::task::yield_now().await;
        }
        let cpu = cpu_ns() - start;
        let stats = f.dht.stats();
        let (sent_keys, sends, sources) = {
            let wire = lock(&f.wire);
            (
                wire.len(),
                wire.values().map(Vec::len).sum::<usize>(),
                wire.values().flatten().collect::<HashSet<_>>().len(),
            )
        };
        let with_reply = results.iter().filter(|r| r.aware + r.unaware > 0).count();
        let useful = results.iter().filter(|r| !r.peers.is_empty()).count();
        let refused = results
            .iter()
            .filter(|r| r.throttled && r.aware + r.unaware == 0)
            .count();
        let zero_send = results.len() - sent_keys;
        let drops = stats.v4.dropped;
        eprintln!(
            "traversals={n} sends={sends} identities_used={sources} zero_send={zero_send} refused={refused} spacing={} budget={} txn_full={} replies={} answered_keys={with_reply} useful_keys={useful} timeouts={} cpu_ns={cpu} ns_per_useful={:?}",
            drops.throttled_spacing,
            drops.throttled_budget_fetch,
            drops.throttled_txn_full,
            stats.responses_received,
            stats.timeouts,
            cpu.checked_div(useful as u64)
        );
        assert_eq!(results.iter().map(|r| r.sends).sum::<u64>(), sends as u64);
        assert_eq!(stats.queries_sent.get_peers, sends as u64);
        assert_eq!(stats.responses_received, sends as u64);
        assert_eq!(stats.timeouts, 0);
        assert_eq!(sent_keys, with_reply);
        assert_eq!(refused, zero_send);
        assert_eq!(sources, IDENTITIES as usize);
        assert_eq!(drops.send_error, 0);
        f.finish().await;
    }
    // Differentiate actual per-RPC timeouts from local refusals and shutdown.
    for cancel in [false, true] {
        let f = Fixture::new(1, true).await;
        let reports = f.run(1, Duration::from_secs(12), cancel).await;
        let stats = f.dht.stats();
        assert!(reports[0].peers.is_empty());
        assert_eq!(stats.responses_received, 0);
        assert_eq!(stats.timeouts, u64::from(!cancel));
        assert!(stats.queries_sent.get_peers > 0);
        eprintln!(
            "silent sends={} replies=0 timeouts={} cancelled_traversals={}",
            stats.queries_sent.get_peers,
            stats.timeouts,
            u8::from(cancel)
        );
        f.finish().await;
    }
}
