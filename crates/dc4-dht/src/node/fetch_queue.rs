//! Fetch contenders queue by the same host key as the shared spacing rule.
//! Only the front waiter runs a timer. No queued task holds a spacing slot,
//! a packet token, or an outstanding RPC. Dropping the future leaves the FIFO.
use super::*;
use crate::compact::AddrKey;
use std::collections::HashMap;
use tokio::sync::Semaphore;

const HOST_LIMIT: usize = 16_384;
const PER_HOST: u32 = 64;

#[derive(Default)]
pub(super) struct Queues(HashMap<AddrKey, (Arc<Semaphore>, u32)>);

struct Ticket<'a> {
    shared: &'a Mutex<Shared>,
    key: AddrKey,
    queue: Arc<Semaphore>,
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        let mut shared = lock(self.shared);
        if let Some((_, count)) = shared.fetch_queues.0.get_mut(&self.key) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                shared.fetch_queues.0.remove(&self.key);
            }
        }
    }
}

impl Shared {
    /// Preview only. A main-budget query or scrape may change this before
    /// we send. Earlier eligible candidates break ties in distance order.
    pub(crate) fn fetch_delay(&self, addr: &SocketAddr, now: Instant) -> Option<Duration> {
        let (key, wait, spacing) = self.spacing.preview(addr, now)?;
        let pending = match self.fetch_queues.0.get(&key) {
            Some((_, n)) if *n < PER_HOST => *n,
            None if self.fetch_queues.0.len() < HOST_LIMIT => 0,
            _ => return None,
        };
        Some(wait.saturating_add(spacing.saturating_mul(pending)))
    }
}

impl Inner {
    /// Serialize same-host fetches across all identities. The semaphore
    /// queues fairly; a newly arrived query cannot overtake an older waiter.
    pub(super) async fn fetch_slot(
        &self,
        sock: &SocketNode,
        addr: SocketAddr,
        deadline: Instant,
    ) -> Result<(), QueryError> {
        let counters = self.counters.family(sock.family);
        let blocked = || {
            counters.drop_packet(DropReason::ThrottledSpacing);
            QueryError::Throttled
        };
        let start = Instant::now();
        let until = after(start, self.cfg.tuning.max_send_wait).min(deadline);
        let ticket = {
            let mut shared = lock(&self.shared);
            if shared
                .fetch_delay(&addr, start)
                .is_none_or(|d| after_skip(start, d) > until)
            {
                return Err(blocked());
            }
            let key = self.policy.host_key(&addr);
            let (queue, count) = shared
                .fetch_queues
                .0
                .entry(key)
                .or_insert_with(|| (Arc::new(Semaphore::new(1)), 0));
            *count = count.saturating_add(1);
            Ticket {
                shared: &self.shared,
                key,
                queue: queue.clone(),
            }
        };
        let _front = tokio::select! {
            biased;
            () = self.cancel.cancelled() => return Err(QueryError::Cancelled),
            permit = tokio::time::timeout_at(until, ticket.queue.acquire()) =>
                permit.map_err(|_| blocked())?.map_err(|_| QueryError::Cancelled)?,
        };
        loop {
            let now = Instant::now();
            let (_, delay, _) = lock(&self.shared)
                .spacing
                .preview(&addr, now)
                .ok_or_else(blocked)?;
            if after_skip(now, delay) > until {
                return Err(blocked());
            }
            if !delay.is_zero() {
                if !self.sleep(delay).await {
                    return Err(QueryError::Cancelled);
                }
                continue;
            }
            // No resources are reserved while awaiting socket readiness.
            tokio::select! {
                biased;
                () = self.cancel.cancelled() => return Err(QueryError::Cancelled),
                ready = tokio::time::timeout_at(until, sock.socket.writable()) => {
                    ready.map_err(|_| blocked())?.map_err(|_| QueryError::Send)?;
                }
            }
            if !self
                .acquire_fetch_budget(until.saturating_duration_since(Instant::now()))
                .await
            {
                if self.cancel.is_cancelled() {
                    return Err(QueryError::Cancelled);
                }
                counters.drop_packet(DropReason::ThrottledBudgetFetch);
                return Err(QueryError::Throttled);
            }
            // No await after charging the bucket until try_send_to. Recheck
            // host eligibility because other query types share spacing.
            let now = Instant::now();
            if now >= deadline
                || now > until
                || self.cancel.is_cancelled()
                || !self.may_contact(sock.family, &addr)
            {
                lock(&self.fetch_budget).refund(1);
                return Err(if self.cancel.is_cancelled() {
                    QueryError::Cancelled
                } else if now >= deadline || now > until {
                    blocked()
                } else {
                    QueryError::Filtered
                });
            }
            if lock(&self.shared)
                .spacing
                .reserve(&addr, now, Duration::ZERO)
                .is_some()
            {
                return Ok(());
            }
            lock(&self.fetch_budget).refund(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Poll;

    async fn node() -> Inner {
        let (tx, _) = mpsc::channel(1);
        Inner::new(
            DhtConfig {
                bind_v4: Some("127.0.0.1:0".parse().unwrap()),
                bind_v6: None,
                bootstrap: vec![],
                sampler: false,
                state_file: None,
                allow_private_addrs: true,
                identities: 2,
                ..DhtConfig::default()
            },
            tx,
        )
        .await
        .unwrap()
    }

    fn slot(
        inner: &Inner,
        address: SocketAddr,
        identity: usize,
    ) -> impl Future<Output = Result<(), QueryError>> + '_ {
        inner.fetch_slot(
            &inner.sockets[identity],
            address,
            Instant::now() + Duration::from_secs(6),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn one_fifo_per_host_with_cancellation_and_no_cold_host_starvation() {
        let inner = node().await;
        let host = SocketAddr::from(([127, 1, 0, 1], 3100));
        let other_port = SocketAddr::new(host.ip(), 3101);
        let cold = SocketAddr::from(([127, 2, 0, 1], 3100));
        let spacing = inner.cfg.tuning.per_address_query_spacing;
        slot(&inner, host, 0).await.unwrap();
        let start = Instant::now();
        let mut first = Box::pin(slot(&inner, host, 1));
        let mut second = Box::pin(slot(&inner, other_port, 0));
        let mut third = Box::pin(slot(&inner, host, 1));
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());
        assert!(futures::poll!(&mut third).is_pending());
        slot(&inner, cold, 1).await.unwrap();
        assert!(start.elapsed().is_zero());
        // Drop a sleeping leader. The next waiter should still acquire the
        // very first available slot. Poll the youngest first to test FIFO.
        drop(first);
        tokio::time::advance(spacing).await;
        assert!(futures::poll!(&mut third).is_pending());
        second.await.unwrap();
        assert_eq!(start.elapsed(), spacing);
        assert!(matches!(futures::poll!(&mut third), Poll::Pending));
        third.await.unwrap();
        assert_eq!(start.elapsed(), spacing * 2);
        assert!(lock(&inner.shared).fetch_queues.0.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_and_out_of_deadline_waits_consume_no_spacing() {
        let inner = node().await;
        let host = SocketAddr::from(([127, 1, 0, 1], 3100));
        slot(&inner, host, 0).await.unwrap();
        let now = Instant::now();
        let delay = inner.cfg.tuning.per_address_query_spacing;
        let mut first = Box::pin(slot(&inner, host, 1));
        assert!(futures::poll!(&mut first).is_pending());
        let result = inner
            .fetch_slot(&inner.sockets[0], host, now + delay / 2)
            .await;
        assert_eq!(result, Err(QueryError::Throttled));
        inner.cancel.cancel();
        assert_eq!(first.await, Err(QueryError::Cancelled));
        assert_eq!(lock(&inner.shared).fetch_delay(&host, now), Some(delay));
        assert_eq!(inner.stats().queries_sent.total(), 0);
    }
}
