//! Feature 10.2: bounded per-gateway metrics, independent of engine state.

use crate::book_cache::CacheLimits;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
};
use tokio::time::Instant;

pub(crate) struct GatewayMetrics {
    start: Instant,
    last_forward_ms: AtomicU64,
    active: AtomicBool,
    received: AtomicU64,
    forwarded: AtomicU64,
    rejected_depth: AtomicU64,
    cache_limits: CacheLimits,
    cached_books: AtomicU64,
    peak_books: AtomicU64,
    peak_levels: AtomicU64,
    snapshot_subscriptions: AtomicU64,
    snapshot_books: AtomicU64,
    snapshot_levels: AtomicU64,
    snapshot_built_books: AtomicU64,
    snapshot_built_levels: AtomicU64,
    snapshot_reused_books: AtomicU64,
    cached_levels: AtomicU64,
    cache_invalidations: AtomicU64,
    no_receivers: AtomicU64,
    clients: AtomicU64,
    connections: AtomicU64,
    lagged_clients: AtomicU64,
    skipped: AtomicU64,
    write_timeouts: AtomicU64,
}

impl Default for GatewayMetrics {
    fn default() -> Self {
        Self::with_cache_limits(CacheLimits::default())
    }
}

impl GatewayMetrics {
    pub(crate) fn with_cache_limits(cache_limits: CacheLimits) -> Self {
        Self {
            cache_limits,
            start: Instant::now(),
            last_forward_ms: AtomicU64::new(0),
            active: AtomicBool::new(false),
            received: AtomicU64::new(0),
            forwarded: AtomicU64::new(0),
            rejected_depth: AtomicU64::new(0),
            cached_books: AtomicU64::new(0),
            peak_books: AtomicU64::new(0),
            peak_levels: AtomicU64::new(0),
            snapshot_subscriptions: AtomicU64::new(0),
            snapshot_books: AtomicU64::new(0),
            snapshot_levels: AtomicU64::new(0),
            snapshot_built_books: AtomicU64::new(0),
            snapshot_built_levels: AtomicU64::new(0),
            snapshot_reused_books: AtomicU64::new(0),
            cached_levels: AtomicU64::new(0),
            cache_invalidations: AtomicU64::new(0),
            no_receivers: AtomicU64::new(0),
            clients: AtomicU64::new(0),
            connections: AtomicU64::new(0),
            lagged_clients: AtomicU64::new(0),
            skipped: AtomicU64::new(0),
            write_timeouts: AtomicU64::new(0),
        }
    }
}

impl GatewayMetrics {
    fn elapsed_ms(&self) -> u64 {
        u64::try_from(self.start.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    pub(crate) fn stream_guard(self: &Arc<Self>) -> StreamGuard {
        self.last_forward_ms.store(self.elapsed_ms(), Relaxed);
        self.active.store(true, Relaxed);
        StreamGuard(Arc::clone(self))
    }

    pub(crate) fn client_guard(self: &Arc<Self>) -> ClientGuard {
        self.clients.fetch_add(1, Relaxed);
        self.connections.fetch_add(1, Relaxed);
        ClientGuard(Arc::clone(self))
    }

    pub(crate) fn received(&self) {
        self.received.fetch_add(1, Relaxed);
    }

    pub(crate) fn rejected_depth(&self) {
        self.rejected_depth.fetch_add(1, Relaxed);
    }

    pub(crate) fn cache_occupancy(&self, (books, levels): (usize, usize)) {
        self.cached_books.store(books as u64, Relaxed);
        self.cached_levels.store(levels as u64, Relaxed);
        self.peak_books.fetch_max(books as u64, Relaxed);
        self.peak_levels.fetch_max(levels as u64, Relaxed);
    }

    /// Count snapshot construction, not delivery to a remote subscriber.
    pub(crate) fn snapshot_subscription(&self, (books, levels): (usize, usize)) {
        self.snapshot_subscriptions.fetch_add(1, Relaxed);
        self.snapshot_books.fetch_add(books as u64, Relaxed);
        self.snapshot_levels.fetch_add(levels as u64, Relaxed);
    }

    pub(crate) fn snapshot_work(&self, work: crate::book_cache::SnapshotWork) {
        self.snapshot_built_books
            .fetch_add(work.built_books as u64, Relaxed);
        self.snapshot_built_levels
            .fetch_add(work.built_levels as u64, Relaxed);
        self.snapshot_reused_books
            .fetch_add(work.reused_books as u64, Relaxed);
    }

    pub(crate) fn cache_invalidated(&self) {
        self.cache_invalidations.fetch_add(1, Relaxed);
    }

    pub(crate) fn forwarded(&self, has_receivers: bool) {
        self.last_forward_ms.store(self.elapsed_ms(), Relaxed);
        self.forwarded.fetch_add(1, Relaxed);
        if !has_receivers {
            self.no_receivers.fetch_add(1, Relaxed);
        }
    }

    pub(crate) fn lagged(&self, skipped: u64) {
        self.lagged_clients.fetch_add(1, Relaxed);
        self.skipped.fetch_add(skipped, Relaxed);
    }

    pub(crate) fn write_timed_out(&self) {
        self.write_timeouts.fetch_add(1, Relaxed);
    }

    pub(crate) fn render(&self) -> String {
        let idle = self
            .elapsed_ms()
            .saturating_sub(self.last_forward_ms.load(Relaxed)) as f64
            / 1000.0;
        let mut result = String::new();
        // Fixed metric names and no user-controlled labels or secret values.
        macro_rules! metric {
            ($name:literal, $kind:literal, $help:literal, $value:expr) => {{
                use std::fmt::Write;
                let _ = writeln!(
                    result,
                    concat!(
                        "# HELP apexes_gateway_",
                        $name,
                        " ",
                        $help,
                        "\n# TYPE apexes_gateway_",
                        $name,
                        " ",
                        $kind,
                        "\napexes_gateway_",
                        $name,
                        " {}"
                    ),
                    $value
                );
            }};
        }
        metric!(
            "stream_active",
            "gauge",
            "Upstream forwarding task active (not exchange connectivity).",
            u8::from(self.active.load(Relaxed))
        );
        metric!(
            "idle_seconds",
            "gauge",
            "Monotonic seconds since last accepted event or stream start.",
            idle
        );
        metric!(
            "events_received_total",
            "counter",
            "Events received from provider.",
            self.received.load(Relaxed)
        );
        metric!(
            "events_forwarded_total",
            "counter",
            "Events accepted for broadcast.",
            self.forwarded.load(Relaxed)
        );
        metric!(
            "depth_rejected_total",
            "counter",
            "Depth events refused by book cache.",
            self.rejected_depth.load(Relaxed)
        );
        metric!(
            "cached_books",
            "gauge",
            "Retained validated relay books.",
            self.cached_books.load(Relaxed)
        );
        metric!(
            "cached_levels",
            "gauge",
            "Retained relay price levels.",
            self.cached_levels.load(Relaxed)
        );
        metric!(
            "cache_book_limit",
            "gauge",
            "Configured relay book identity capacity.",
            self.cache_limits.books()
        );
        metric!(
            "cache_levels_per_book_limit",
            "gauge",
            "Configured retained levels per book capacity.",
            self.cache_limits.levels_per_book()
        );
        metric!(
            "cache_total_levels_limit",
            "gauge",
            "Configured aggregate retained level capacity.",
            self.cache_limits.total_levels()
        );
        metric!(
            "cache_peak_books",
            "gauge",
            "Peak retained book count since process start.",
            self.peak_books.load(Relaxed)
        );
        metric!(
            "cache_peak_levels",
            "gauge",
            "Peak retained level count since process start.",
            self.peak_levels.load(Relaxed)
        );
        metric!(
            "cache_snapshot_subscriptions_total",
            "counter",
            "Atomic snapshot subscription constructions.",
            self.snapshot_subscriptions.load(Relaxed)
        );
        metric!(
            "cache_snapshot_books_total",
            "counter",
            "Books included in constructed subscription snapshots.",
            self.snapshot_books.load(Relaxed)
        );
        metric!(
            "cache_snapshot_levels_total",
            "counter",
            "Levels included in constructed subscription snapshots.",
            self.snapshot_levels.load(Relaxed)
        );
        metric!(
            "cache_snapshot_built_books_total",
            "counter",
            "Immutable book snapshots materialized on subscription.",
            self.snapshot_built_books.load(Relaxed)
        );
        metric!(
            "cache_snapshot_built_levels_total",
            "counter",
            "Price levels copied during book snapshot materialization.",
            self.snapshot_built_levels.load(Relaxed)
        );
        metric!(
            "cache_snapshot_reused_books_total",
            "counter",
            "Book snapshot references reused on subscription.",
            self.snapshot_reused_books.load(Relaxed)
        );
        metric!(
            "cache_invalidations_total",
            "counter",
            "Locally generated relay invalidations.",
            self.cache_invalidations.load(Relaxed)
        );
        metric!(
            "no_receivers_total",
            "counter",
            "Accepted events with no broadcast receivers.",
            self.no_receivers.load(Relaxed)
        );
        metric!(
            "clients",
            "gauge",
            "Active market WebSocket handlers.",
            self.clients.load(Relaxed)
        );
        metric!(
            "client_connections_total",
            "counter",
            "Market WebSocket handlers started.",
            self.connections.load(Relaxed)
        );
        metric!(
            "lagged_clients_total",
            "counter",
            "Market clients closed after receiver lag.",
            self.lagged_clients.load(Relaxed)
        );
        metric!(
            "client_skipped_events_total",
            "counter",
            "Events skipped as reported by lagged receivers.",
            self.skipped.load(Relaxed)
        );
        metric!(
            "client_write_timeouts_total",
            "counter",
            "Outbound market WebSocket operations exceeding their write deadline.",
            self.write_timeouts.load(Relaxed)
        );
        result
    }
}

pub(crate) struct StreamGuard(Arc<GatewayMetrics>);
impl Drop for StreamGuard {
    fn drop(&mut self) {
        self.0.active.store(false, Relaxed);
    }
}

pub(crate) struct ClientGuard(Arc<GatewayMetrics>);
impl Drop for ClientGuard {
    fn drop(&mut self) {
        self.0.clients.fetch_sub(1, Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test(start_paused = true)]
    async fn monotonic_age_and_guard_cleanup() {
        let metrics = Arc::new(GatewayMetrics::default());
        tokio::time::advance(Duration::from_secs(10)).await;
        let stream = metrics.stream_guard();
        assert!(metrics.render().contains("apexes_gateway_idle_seconds 0\n"));
        tokio::time::advance(Duration::from_secs(17)).await;
        metrics.received();
        metrics.rejected_depth();
        assert!(
            metrics
                .render()
                .contains("apexes_gateway_idle_seconds 17\n")
        );
        metrics.received();
        metrics.forwarded(false);
        assert!(metrics.render().contains("apexes_gateway_idle_seconds 0\n"));
        let client = metrics.client_guard();
        metrics.lagged(7);
        drop(client);
        drop(stream);
        let text = metrics.render();
        for line in [
            "stream_active 0",
            "clients 0",
            "client_connections_total 1",
            "lagged_clients_total 1",
            "client_skipped_events_total 7",
            "no_receivers_total 1",
        ] {
            assert!(text.contains(&format!("apexes_gateway_{line}\n")));
        }
    }
}

#[cfg(test)]
mod capacity_tests {
    use super::*;
    #[test]
    fn capacity_peaks_and_snapshot_copy_counters_survive_invalidation() {
        let metrics = GatewayMetrics::with_cache_limits(CacheLimits::try_new(4, 10, 25).unwrap());
        metrics.cache_occupancy((3, 20));
        metrics.snapshot_subscription((3, 20));
        metrics.cache_occupancy((1, 8));
        metrics.snapshot_subscription((1, 8));
        metrics.cache_occupancy((0, 0));
        metrics.snapshot_subscription((0, 0));
        let text = metrics.render();
        for line in [
            "cache_book_limit 4",
            "cache_levels_per_book_limit 10",
            "cache_total_levels_limit 25",
            "cached_books 0",
            "cached_levels 0",
            "cache_peak_books 3",
            "cache_peak_levels 20",
            "cache_snapshot_subscriptions_total 3",
            "cache_snapshot_books_total 4",
            "cache_snapshot_levels_total 28",
        ] {
            assert!(
                text.contains(&format!("apexes_gateway_{line}\n")),
                "missing {line}"
            );
        }
    }
}
