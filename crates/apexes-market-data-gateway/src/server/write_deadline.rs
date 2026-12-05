//! Each outbound operation has a monotonic deadline. A cancelled or
//! failed sink operation may have written a partial frame: never reuse it.
use crate::{metrics::GatewayMetrics, session_audit::SessionEnd};
use axum::extract::ws::Message;
use futures::{Sink, SinkExt};
use std::{sync::Arc, time::Duration};

pub(super) const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) struct Writer<S> {
    sink: S,
    metrics: Arc<GatewayMetrics>,
    usable: bool,
}

impl<S: Sink<Message> + Unpin> Writer<S> {
    pub(super) fn new(sink: S, metrics: Arc<GatewayMetrics>) -> Self {
        Self {
            sink,
            metrics,
            usable: true,
        }
    }

    pub(super) async fn send(&mut self, message: Message) -> Result<(), SessionEnd> {
        if !self.usable {
            return Err(SessionEnd::SendFailed);
        }
        // Mark unusable before awaiting: external cancellation must also
        // prevent a later operation on an uncertain sink.
        self.usable = false;
        let result = tokio::time::timeout(WRITE_TIMEOUT, self.sink.send(message)).await;
        self.complete(result)
    }

    pub(super) async fn flush(&mut self) -> Result<(), SessionEnd> {
        if !self.usable {
            return Err(SessionEnd::SendFailed);
        }
        self.usable = false;
        let result = tokio::time::timeout(WRITE_TIMEOUT, self.sink.flush()).await;
        self.complete(result)
    }

    fn complete(
        &mut self,
        result: Result<Result<(), S::Error>, tokio::time::error::Elapsed>,
    ) -> Result<(), SessionEnd> {
        match result {
            Ok(Ok(())) => {
                self.usable = true;
                Ok(())
            }
            Ok(Err(_)) => Err(SessionEnd::SendFailed),
            Err(_) => {
                self.metrics.write_timed_out();
                tracing::warn!("market data client write timed out; closing socket");
                Err(SessionEnd::SendFailed)
            }
        }
    }

    /// Try to emit a protocol-level close within the same bounded deadline.
    /// The original termination reason is preserved even if this fails.
    pub(super) async fn close_gracefully(&mut self) {
        let _ = self.send(Message::Close(None)).await;
        self.usable = false;
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use futures::StreamExt;
    use std::{
        pin::Pin,
        sync::Mutex,
        task::{Context, Poll, Waker},
    };

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(super) enum Phase {
        Ready,
        Flush,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(super) enum Behavior {
        Pass,
        Pending(Phase),
        Fail(Phase),
        FailStart,
    }

    #[derive(Debug)]
    struct State {
        behavior: Behavior,
        frames: Vec<Message>,
        ready_polls: usize,
        flush_polls: usize,
        waker: Option<Waker>,
    }

    #[derive(Clone)]
    pub(super) struct Probe(Arc<Mutex<State>>);

    impl Probe {
        pub(super) fn frames(&self) -> Vec<Message> {
            self.0.lock().unwrap().frames.clone()
        }

        pub(super) fn polls(&self) -> (usize, usize) {
            let state = self.0.lock().unwrap();
            (state.ready_polls, state.flush_polls)
        }

        fn set(&self, behavior: Behavior) {
            let waker = {
                let mut state = self.0.lock().unwrap();
                state.behavior = behavior;
                state.waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }

    pub(super) struct FakeSink(Probe);

    impl FakeSink {
        pub(super) fn new(behavior: Behavior) -> (Self, Probe) {
            let probe = Probe(Arc::new(Mutex::new(State {
                behavior,
                frames: vec![],
                ready_polls: 0,
                flush_polls: 0,
                waker: None,
            })));
            (Self(probe.clone()), probe)
        }

        fn poll_phase(&self, cx: &Context<'_>, phase: Phase) -> Poll<Result<(), ()>> {
            let mut state = self.0.0.lock().unwrap();
            match phase {
                Phase::Ready => state.ready_polls += 1,
                Phase::Flush => state.flush_polls += 1,
            }
            match state.behavior {
                Behavior::Pending(p) if p == phase => {
                    state.waker = Some(cx.waker().clone());
                    Poll::Pending
                }
                Behavior::Fail(p) if p == phase => Poll::Ready(Err(())),
                _ => Poll::Ready(Ok(())),
            }
        }
    }

    impl Sink<Message> for FakeSink {
        type Error = ();

        fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), ()>> {
            self.poll_phase(cx, Phase::Ready)
        }

        fn start_send(self: Pin<&mut Self>, message: Message) -> Result<(), ()> {
            let mut state = self.0.0.lock().unwrap();
            if state.behavior == Behavior::FailStart {
                return Err(());
            }
            state.frames.push(message);
            Ok(())
        }

        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), ()>> {
            self.poll_phase(cx, Phase::Flush)
        }

        fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), ()>> {
            self.poll_phase(cx, Phase::Flush)
        }
    }

    pub(super) fn timeout_count(metrics: &GatewayMetrics, expected: u64) {
        assert!(metrics.render().contains(&format!(
            "apexes_gateway_client_write_timeouts_total {expected}\n"
        )));
    }

    fn frame(n: u8) -> Message {
        Message::Binary(vec![n].into())
    }

    #[tokio::test(start_paused = true)]
    async fn successful_sends_and_flushes_keep_order_and_use_no_timeout_budget() {
        let metrics = Arc::new(GatewayMetrics::default());
        let (sink, probe) = FakeSink::new(Behavior::Pass);
        let mut writer = Writer::new(sink, metrics.clone());
        for n in 0..4 {
            writer.send(frame(n)).await.unwrap();
            writer.flush().await.unwrap();
        }
        writer.close_gracefully().await;
        assert_eq!(
            probe.frames(),
            vec![frame(0), frame(1), frame(2), frame(3), Message::Close(None)]
        );
        assert!(writer.send(frame(5)).await.is_err());
        timeout_count(&metrics, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn readiness_and_partial_flush_stalls_have_same_bounded_terminal_outcome() {
        for phase in [Phase::Ready, Phase::Flush] {
            let metrics = Arc::new(GatewayMetrics::default());
            let (sink, probe) = FakeSink::new(Behavior::Pending(phase));
            let mut writer = Writer::new(sink, metrics.clone());
            let start = tokio::time::Instant::now();
            assert!(matches!(
                writer.send(frame(1)).await,
                Err(SessionEnd::SendFailed)
            ));
            assert_eq!(start.elapsed(), WRITE_TIMEOUT);
            timeout_count(&metrics, 1);
            let frames = probe.frames();
            assert_eq!(frames.len(), usize::from(phase == Phase::Flush));
            let polls = probe.polls();
            probe.set(Behavior::Pass);
            assert!(writer.send(frame(2)).await.is_err());
            assert!(writer.flush().await.is_err());
            writer.close_gracefully().await;
            assert_eq!(probe.frames(), frames);
            assert_eq!(probe.polls(), polls);
            timeout_count(&metrics, 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn one_deadline_covers_ready_and_flush_combined() {
        let metrics = Arc::new(GatewayMetrics::default());
        let (sink, probe) = FakeSink::new(Behavior::Pending(Phase::Ready));
        let mut writer = Writer::new(sink, metrics.clone());
        let signal = probe.clone();
        let switch = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(3)).await;
            signal.set(Behavior::Pending(Phase::Flush));
        });
        let start = tokio::time::Instant::now();
        assert!(writer.send(frame(1)).await.is_err());
        switch.await.unwrap();
        assert_eq!(start.elapsed(), WRITE_TIMEOUT);
        assert_eq!(probe.frames(), vec![frame(1)]);
        timeout_count(&metrics, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn flush_timeout_and_close_timeout_are_counted_once() {
        for close in [false, true] {
            let metrics = Arc::new(GatewayMetrics::default());
            let (sink, probe) = FakeSink::new(Behavior::Pending(Phase::Flush));
            let mut writer = Writer::new(sink, metrics.clone());
            let start = tokio::time::Instant::now();
            if close {
                writer.close_gracefully().await;
                assert_eq!(probe.frames(), vec![Message::Close(None)]);
            } else {
                assert!(writer.flush().await.is_err());
                assert!(probe.frames().is_empty());
            }
            assert_eq!(start.elapsed(), WRITE_TIMEOUT);
            writer.close_gracefully().await;
            timeout_count(&metrics, 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn ordinary_errors_are_not_timeouts_and_sink_is_never_reused() {
        for behavior in [
            Behavior::Fail(Phase::Ready),
            Behavior::FailStart,
            Behavior::Fail(Phase::Flush),
        ] {
            let metrics = Arc::new(GatewayMetrics::default());
            let (sink, probe) = FakeSink::new(behavior);
            let mut writer = Writer::new(sink, metrics.clone());
            let start = tokio::time::Instant::now();
            assert!(writer.send(frame(1)).await.is_err());
            assert_eq!(start.elapsed(), Duration::ZERO);
            let frames = probe.frames();
            probe.set(Behavior::Pass);
            assert!(writer.send(frame(2)).await.is_err());
            assert_eq!(probe.frames(), frames);
            timeout_count(&metrics, 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancellation_after_poll_poisoned_sink_cannot_emit_another_frame() {
        let metrics = Arc::new(GatewayMetrics::default());
        let (sink, probe) = FakeSink::new(Behavior::Pending(Phase::Flush));
        let mut writer = Writer::new(sink, metrics.clone());
        assert!(
            tokio::time::timeout(Duration::from_secs(1), writer.send(frame(1)))
                .await
                .is_err()
        );
        probe.set(Behavior::Pass);
        assert!(writer.send(frame(2)).await.is_err());
        assert_eq!(probe.frames(), vec![frame(1)]);
        timeout_count(&metrics, 0);
    }

    fn event(sequence: u32) -> apexes_core::MarketEvent {
        use apexes_core::{MarketEvent, Tick, Venue};
        use rust_decimal::Decimal;
        MarketEvent::Tick(Tick {
            symbol: "SYNTHUSDT".into(),
            venue: Venue::Binance,
            bid_price: Decimal::from(sequence + 100),
            ask_price: Decimal::from(sequence + 101),
            bid_size: Decimal::ONE,
            ask_size: Decimal::ONE,
            timestamp: chrono::DateTime::from_timestamp(i64::from(sequence), 0).unwrap(),
        })
    }

    fn event_frame(sequence: u32) -> Message {
        Message::Text(serde_json::to_string(&event(sequence)).unwrap().into())
    }

    async fn wait_frames(probe: &Probe, expected: usize) {
        for _ in 0..100 {
            if probe.frames().len() == expected {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("expected {expected} observed frames");
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_live_session_does_not_block_healthy_consumer_or_replay_suffix() {
        use super::super::forward_live;
        use futures::stream;
        let metrics = Arc::new(GatewayMetrics::default());
        let (tx, slow_rx) = tokio::sync::broadcast::channel(2);
        let fast_rx = tx.subscribe();
        let (slow, slow_probe) = FakeSink::new(Behavior::Pending(Phase::Flush));
        let (fast, fast_probe) = FakeSink::new(Behavior::Pass);
        let slow_metrics = metrics.clone();
        let fast_metrics = metrics.clone();
        let slow_task = tokio::spawn(async move {
            let _guard = slow_metrics.client_guard(false);
            let mut writer = Writer::new(slow, slow_metrics.clone());
            forward_live(
                &mut writer,
                stream::pending::<Result<Message, ()>>(),
                slow_rx,
                &slow_metrics,
            )
            .await
        });
        let fast_task = tokio::spawn(async move {
            let _guard = fast_metrics.client_guard(false);
            let mut writer = Writer::new(fast, fast_metrics.clone());
            forward_live(
                &mut writer,
                stream::pending::<Result<Message, ()>>(),
                fast_rx,
                &fast_metrics,
            )
            .await
        });
        let start = tokio::time::Instant::now();
        for sequence in 0..8 {
            tx.send(event(sequence)).unwrap();
            wait_frames(&fast_probe, sequence as usize + 1).await;
            if sequence == 0 {
                wait_frames(&slow_probe, 1).await;
            }
        }
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(slow_probe.frames(), vec![event_frame(0)]);
        drop(tx);
        assert!(matches!(fast_task.await.unwrap(), SessionEnd::SourceClosed));
        let mut expected: Vec<_> = (0..8).map(event_frame).collect();
        expected.push(Message::Close(None));
        assert_eq!(fast_probe.frames(), expected);
        assert!(matches!(slow_task.await.unwrap(), SessionEnd::SendFailed));
        assert_eq!(start.elapsed(), WRITE_TIMEOUT);
        assert_eq!(slow_probe.frames(), vec![event_frame(0)]);
        timeout_count(&metrics, 1);
        let rendered = metrics.render();
        assert!(rendered.contains("apexes_gateway_clients 0\n"));
        assert!(rendered.contains("apexes_gateway_client_connections_total 2\n"));
        // A write timeout is not a receiver-reported lag event.
        assert!(rendered.contains("apexes_gateway_lagged_clients_total 0\n"));
    }

    #[tokio::test(start_paused = true)]
    async fn lagged_session_preserves_lag_reason_even_when_close_flush_stalls() {
        use super::super::forward_live;
        let metrics = Arc::new(GatewayMetrics::default());
        let (tx, rx) = tokio::sync::broadcast::channel(2);
        for sequence in 0..5 {
            tx.send(event(sequence)).unwrap();
        }
        let (sink, probe) = FakeSink::new(Behavior::Pending(Phase::Flush));
        let mut writer = Writer::new(sink, metrics.clone());
        let start = tokio::time::Instant::now();
        let reason = forward_live(
            &mut writer,
            futures::stream::pending::<Result<Message, ()>>(),
            rx,
            &metrics,
        )
        .await;
        assert!(matches!(reason, SessionEnd::Lagged));
        assert_eq!(start.elapsed(), WRITE_TIMEOUT);
        assert_eq!(probe.frames(), vec![Message::Close(None)]);
        timeout_count(&metrics, 1);
        let rendered = metrics.render();
        assert!(rendered.contains("apexes_gateway_lagged_clients_total 1\n"));
        assert!(rendered.contains("apexes_gateway_client_skipped_events_total 3\n"));
    }

    #[tokio::test(start_paused = true)]
    async fn ping_flush_and_source_close_are_bounded_by_the_same_deadline() {
        use super::super::forward_live;
        for ping in [true, false] {
            let metrics = Arc::new(GatewayMetrics::default());
            let (tx, rx) = tokio::sync::broadcast::channel(2);
            let (sink, probe) = FakeSink::new(Behavior::Pending(Phase::Flush));
            let mut writer = Writer::new(sink, metrics.clone());
            let start = tokio::time::Instant::now();
            let reason = if ping {
                let incoming = futures::stream::iter([Ok::<_, ()>(Message::Ping(vec![1].into()))])
                    .chain(futures::stream::pending());
                let reason = forward_live(&mut writer, incoming, rx, &metrics).await;
                drop(tx);
                reason
            } else {
                drop(tx);
                forward_live(
                    &mut writer,
                    futures::stream::pending::<Result<Message, ()>>(),
                    rx,
                    &metrics,
                )
                .await
            };
            assert_eq!(start.elapsed(), WRITE_TIMEOUT);
            if ping {
                assert!(matches!(reason, SessionEnd::SendFailed));
                assert!(probe.frames().is_empty());
            } else {
                assert!(matches!(reason, SessionEnd::SourceClosed));
                assert_eq!(probe.frames(), vec![Message::Close(None)]);
            }
            timeout_count(&metrics, 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn recovered_backpressure_before_deadline_is_not_failure() {
        let metrics = Arc::new(GatewayMetrics::default());
        let (sink, probe) = FakeSink::new(Behavior::Pending(Phase::Ready));
        let mut writer = Writer::new(sink, metrics.clone());
        let signal = probe.clone();
        let release = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(4)).await;
            signal.set(Behavior::Pass);
        });
        let start = tokio::time::Instant::now();
        writer.send(frame(1)).await.unwrap();
        release.await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_secs(4));
        writer.send(frame(2)).await.unwrap();
        assert_eq!(probe.frames(), vec![frame(1), frame(2)]);
        timeout_count(&metrics, 0);
    }
}
