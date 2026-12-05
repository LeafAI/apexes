//! Fixed-cardinality WebSocket handler accounting. Only start/drop/scrape
//! acquire this short synchronous mutex; no lock is held across an await.
use crate::session_audit::SessionEnd;
use std::{
    fmt::Write,
    sync::{Arc, Mutex, MutexGuard},
};
use tokio::time::Instant;

const MODES: [&str; 2] = ["live", "replay_requested"];
const BOUNDS_SECONDS: [u64; 6] = [1, 5, 30, 60, 300, 3600];
const REASONS: usize = SessionEnd::ALL.len() + 1;
const DROPPED: usize = REASONS - 1;

#[derive(Clone, Copy, Default)]
struct ModeMetrics {
    started: u64,
    active: u64,
    ended: [u64; REASONS],
    duration_buckets: [u64; BOUNDS_SECONDS.len()],
    duration_ns: u128,
}

impl ModeMetrics {
    fn completed(self) -> u64 {
        self.ended.iter().sum()
    }

    fn finish(&mut self, reason: Option<SessionEnd>, elapsed_ns: u128) {
        self.active -= 1;
        let index = reason.map_or(DROPPED, |value| {
            SessionEnd::ALL
                .iter()
                .position(|&r| r == value)
                .expect("known session reason")
        });
        self.ended[index] += 1;
        for (bucket, bound) in self.duration_buckets.iter_mut().zip(BOUNDS_SECONDS) {
            if elapsed_ns <= u128::from(bound) * 1_000_000_000 {
                *bucket += 1;
            }
        }
        self.duration_ns += elapsed_ns;
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct Snapshot([ModeMetrics; MODES.len()]);

impl Snapshot {
    pub(super) fn active(&self) -> u64 {
        self.0.iter().map(|m| m.active).sum()
    }

    pub(super) fn started(&self) -> u64 {
        self.0.iter().map(|m| m.started).sum()
    }

    pub(super) fn render(&self, out: &mut String) {
        // Fixed labels only. All mode-specific series and legacy aggregate
        // counts come from one copied ledger snapshot.
        const STARTED: &str = "apexes_gateway_sessions_started_total";
        const ACTIVE: &str = "apexes_gateway_sessions_active";
        const ENDED: &str = "apexes_gateway_sessions_ended_total";
        const DURATION: &str = "apexes_gateway_session_duration_seconds";
        for (name, kind, help) in [
            (
                STARTED,
                "counter",
                "Market WebSocket handlers started by requested mode.",
            ),
            (
                ACTIVE,
                "gauge",
                "Active market WebSocket handlers by requested mode.",
            ),
            (
                ENDED,
                "counter",
                "Market WebSocket handlers ended by recorded termination reason.",
            ),
            (
                DURATION,
                "histogram",
                "Monotonic handler lifetime through guard drop, including audit waits.",
            ),
        ] {
            let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
            for (mode, metrics) in MODES.iter().zip(self.0) {
                match name {
                    STARTED => {
                        let _ = writeln!(out, "{name}{{mode=\"{mode}\"}} {}", metrics.started);
                    }
                    ACTIVE => {
                        let _ = writeln!(out, "{name}{{mode=\"{mode}\"}} {}", metrics.active);
                    }
                    ENDED => {
                        for (i, reason) in SessionEnd::ALL
                            .iter()
                            .map(|r| r.label())
                            .chain(std::iter::once("handler_dropped"))
                            .enumerate()
                        {
                            let _ = writeln!(
                                out,
                                "{name}{{mode=\"{mode}\",reason=\"{reason}\"}} {}",
                                metrics.ended[i]
                            );
                        }
                    }
                    DURATION => {
                        for (bound, count) in BOUNDS_SECONDS.iter().zip(metrics.duration_buckets) {
                            let _ = writeln!(
                                out,
                                "{name}_bucket{{mode=\"{mode}\",le=\"{bound}\"}} {count}"
                            );
                        }
                        let completed = metrics.completed();
                        let _ = writeln!(
                            out,
                            "{name}_bucket{{mode=\"{mode}\",le=\"+Inf\"}} {completed}"
                        );
                        let _ = writeln!(
                            out,
                            "{name}_sum{{mode=\"{mode}\"}} {}.{:09}",
                            metrics.duration_ns / 1_000_000_000,
                            metrics.duration_ns % 1_000_000_000
                        );
                        let _ = writeln!(out, "{name}_count{{mode=\"{mode}\"}} {completed}");
                    }
                    _ => unreachable!("fixed metric family"),
                }
            }
        }
    }
}

#[derive(Default)]
pub(super) struct SessionMetrics(Mutex<Snapshot>);

impl SessionMetrics {
    fn lock(&self) -> MutexGuard<'_, Snapshot> {
        self.0.lock().unwrap_or_else(|poison| poison.into_inner())
    }

    pub(super) fn snapshot(&self) -> Snapshot {
        *self.lock()
    }

    pub(super) fn start(self: &Arc<Self>, replay_requested: bool) -> ClientGuard {
        let mode = usize::from(replay_requested);
        {
            let mut state = self.lock();
            state.0[mode].started += 1;
            state.0[mode].active += 1;
        }
        ClientGuard {
            metrics: Arc::clone(self),
            mode,
            started: Instant::now(),
            reason: None,
        }
    }
}

pub(crate) struct ClientGuard {
    metrics: Arc<SessionMetrics>,
    mode: usize,
    started: Instant,
    reason: Option<SessionEnd>,
}

impl ClientGuard {
    /// Store the forwarding result before awaiting the optional close audit.
    /// The handler remains active until the guard is actually dropped.
    pub(crate) fn set_end(&mut self, reason: SessionEnd) {
        if self.reason.is_none() {
            self.reason = Some(reason);
        }
    }
}

impl Drop for ClientGuard {
    fn drop(&mut self) {
        let elapsed_ns = self.started.elapsed().as_nanos();
        self.metrics.lock().0[self.mode].finish(self.reason, elapsed_ns);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn rendered(metrics: &SessionMetrics) -> String {
        let mut output = String::new();
        metrics.snapshot().render(&mut output);
        output
    }

    fn assert_reconciled(snapshot: Snapshot) {
        for mode in snapshot.0 {
            assert_eq!(mode.started, mode.active + mode.completed());
            assert!(mode.duration_buckets.windows(2).all(|w| w[0] <= w[1]));
            assert!(
                mode.duration_buckets
                    .iter()
                    .all(|&count| count <= mode.completed())
            );
        }
    }

    #[test]
    fn empty_ledger_exposes_fixed_zero_series() {
        let metrics = SessionMetrics::default();
        let text = rendered(&metrics);
        let samples: Vec<_> = text.lines().filter(|l| !l.starts_with('#')).collect();
        assert_eq!(samples.len(), 2 * (2 + REASONS + BOUNDS_SECONDS.len() + 3));
        assert_eq!(
            samples
                .iter()
                .collect::<std::collections::HashSet<_>>()
                .len(),
            samples.len()
        );
        assert!(
            samples
                .iter()
                .all(|line| line.ends_with(" 0") || line.ends_with(" 0.000000000"))
        );
        assert_reconciled(metrics.snapshot());
    }

    #[tokio::test(start_paused = true)]
    async fn separate_modes_and_retained_forwarding_reason() {
        let metrics = Arc::new(SessionMetrics::default());
        let mut live = metrics.start(false);
        let mut replay = metrics.start(true);
        assert_eq!(metrics.snapshot().active(), 2);
        assert_eq!(metrics.snapshot().started(), 2);
        live.set_end(SessionEnd::PeerClose);
        // Setting the reason does not decrement active before handler drop.
        assert_eq!(metrics.snapshot().active(), 2);
        tokio::time::advance(Duration::from_secs(1)).await;
        drop(live);
        replay.set_end(SessionEnd::ReplayUnavailable);
        replay.set_end(SessionEnd::SendFailed);
        tokio::time::advance(Duration::from_secs(4)).await;
        drop(replay);
        let snapshot = metrics.snapshot();
        assert_reconciled(snapshot);
        assert_eq!(snapshot.active(), 0);
        assert_eq!(snapshot.started(), 2);
        let text = rendered(&metrics);
        for expected in [
            "sessions_started_total{mode=\"live\"} 1",
            "sessions_ended_total{mode=\"live\",reason=\"peer_close\"} 1",
            "sessions_ended_total{mode=\"replay_requested\",reason=\"replay_unavailable\"} 1",
            "sessions_ended_total{mode=\"replay_requested\",reason=\"send_failed\"} 0",
            "session_duration_seconds_sum{mode=\"live\"} 1.000000000",
            "session_duration_seconds_sum{mode=\"replay_requested\"} 5.000000000",
        ] {
            assert!(
                text.contains(&format!("apexes_gateway_{expected}\n")),
                "{expected}"
            );
        }
    }

    #[test]
    fn all_nine_audit_reasons_and_unclassified_drop_count_once() {
        let metrics = Arc::new(SessionMetrics::default());
        for replay in [false, true] {
            for reason in SessionEnd::ALL {
                let mut guard = metrics.start(replay);
                guard.set_end(reason);
            }
            drop(metrics.start(replay));
        }
        let snapshot = metrics.snapshot();
        assert_reconciled(snapshot);
        for mode in snapshot.0 {
            assert_eq!(mode.ended, [1; REASONS]);
            assert_eq!(mode.completed(), REASONS as u64);
        }
    }

    #[test]
    fn histogram_boundaries_are_inclusive_without_rounding() {
        let mut mode = ModeMetrics {
            started: 4,
            active: 4,
            ..ModeMetrics::default()
        };
        for duration in [0, 1_000_000_000, 1_000_000_001, 3_600_000_000_001] {
            mode.finish(None, duration);
        }
        assert_eq!(mode.duration_buckets, [2, 3, 3, 3, 3, 3]);
        assert_eq!(mode.duration_ns, 3_602_000_000_002);
        assert_eq!(mode.completed(), 4);
        let snapshot = Snapshot([mode, ModeMetrics::default()]);
        assert_reconciled(snapshot);
        let mut text = String::new();
        snapshot.render(&mut text);
        assert!(text.contains("session_duration_seconds_bucket{mode=\"live\",le=\"+Inf\"} 4\n"));
        assert!(text.contains("session_duration_seconds_sum{mode=\"live\"} 3602.000000002\n"));
        assert!(text.contains("session_duration_seconds_count{mode=\"live\"} 4\n"));
    }

    #[tokio::test(start_paused = true)]
    async fn abort_before_forwarding_result_is_unclassified_drop() {
        let metrics = Arc::new(SessionMetrics::default());
        let (ready, started) = tokio::sync::oneshot::channel();
        let task = tokio::spawn({
            let metrics = Arc::clone(&metrics);
            async move {
                let _guard = metrics.start(true);
                ready.send(()).unwrap();
                std::future::pending::<()>().await;
            }
        });
        started.await.unwrap();
        tokio::time::advance(Duration::from_secs(30)).await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        let snapshot = metrics.snapshot();
        assert_reconciled(snapshot);
        assert_eq!(snapshot.0[1].ended[DROPPED], 1);
        assert_eq!(snapshot.0[1].duration_ns, 30_000_000_000);
    }

    #[tokio::test]
    async fn abort_after_forwarding_result_preserves_observed_reason() {
        let metrics = Arc::new(SessionMetrics::default());
        let (ready, started) = tokio::sync::oneshot::channel();
        let task = tokio::spawn({
            let metrics = Arc::clone(&metrics);
            async move {
                let mut guard = metrics.start(false);
                guard.set_end(SessionEnd::Lagged);
                ready.send(()).unwrap();
                std::future::pending::<()>().await;
            }
        });
        started.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(
            rendered(&metrics)
                .contains("sessions_ended_total{mode=\"live\",reason=\"lagged\"} 1\n")
        );
        assert_eq!(metrics.snapshot().0[0].ended[DROPPED], 0);
    }

    #[test]
    fn concurrent_scrapes_reconcile_during_connection_churn() {
        let metrics = Arc::new(SessionMetrics::default());
        std::thread::scope(|scope| {
            for worker in 0..4 {
                let metrics = Arc::clone(&metrics);
                scope.spawn(move || {
                    for _ in 0..100 {
                        let mut guard = metrics.start(worker % 2 == 0);
                        guard.set_end(SessionEnd::PeerEof);
                        std::thread::yield_now();
                    }
                });
            }
            for _ in 0..500 {
                assert_reconciled(metrics.snapshot());
                std::thread::yield_now();
            }
        });
        let snapshot = metrics.snapshot();
        assert_reconciled(snapshot);
        assert_eq!(snapshot.started(), 400);
        assert_eq!(snapshot.active(), 0);
        for mode in snapshot.0 {
            assert_eq!(mode.completed(), 200);
        }
    }
}
