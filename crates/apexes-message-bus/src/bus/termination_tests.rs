//! Real local forwarding termination, including cancellation and unwinding.
use super::*;
use apexes_core::{AssetClass, MarketType, TradeEvent};
use chrono::Utc;
use futures::stream::BoxStream;
use rust_decimal_macros::dec;
use std::pin::Pin;
use std::sync::Mutex as StdMutex;
use std::task::{Context, Poll};
use tokio::sync::oneshot;

fn instrument() -> Instrument {
    Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        None,
        None,
        dec!(0.01),
        dec!(0.01),
        dec!(1),
    )
    .unwrap()
}

fn trade(id: u64) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        price: dec!(100),
        quantity: dec!(1),
        side: None,
        trade_id: Some(id.to_string()),
        timestamp: Utc::now(),
    })
}

fn scope() -> MarketEventScope {
    MarketEventScope::new(&[instrument()]).unwrap()
}

struct Feed(StdMutex<Option<BoxStream<'static, MarketEvent>>>);

impl Feed {
    fn new(stream: impl futures::Stream<Item = MarketEvent> + Send + 'static) -> Self {
        Self(StdMutex::new(Some(stream.boxed())))
    }
}

#[async_trait::async_trait]
impl MarketDataProvider for Feed {
    async fn subscribe(
        &self,
        _: &[Instrument],
    ) -> Result<BoxStream<'static, MarketEvent>, ApexesError> {
        self.0
            .lock()
            .unwrap()
            .take()
            .ok_or_else(|| connection_fault("unexpected resubscription"))
    }
}

async fn interrupted(receiver: &mut ScopedReceiver) {
    for _ in 0..2 {
        let error = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
            .await
            .unwrap()
            .unwrap_err();
        assert!(
            error.to_string().contains("forwarding task interrupted"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn forwarding_panic_preserves_prefix_and_is_terminal_for_every_strict_receiver() {
    let (release, ready) = oneshot::channel();
    let expected = trade(1);
    let stream = futures::stream::once(async move {
        ready.await.unwrap();
        expected
    })
    .chain(futures::stream::poll_fn(|_| {
        panic!("injected provider poll panic")
    }));
    let bus = MarketEventBus::new(Box::new(Feed::new(stream)));
    let mut first = bus.subscribe_scoped(&[instrument()]).await.unwrap();
    let mut peer = bus.subscribe_scoped(&[instrument()]).await.unwrap();
    let mut legacy = bus.subscribe(&[instrument()]).await.unwrap();
    release.send(()).unwrap();
    let a = first.recv().await.unwrap().unwrap();
    assert_eq!(peer.recv().await.unwrap(), Some(a.clone()));
    assert_eq!(legacy.recv().await.unwrap(), a);
    interrupted(&mut first).await;
    interrupted(&mut peer).await;
    assert!(matches!(
        legacy.recv().await,
        Err(broadcast::error::RecvError::Closed)
    ));
    assert!(bus.subscribe_scoped(&[instrument()]).await.is_err());
}

#[tokio::test]
async fn immediate_panic_cannot_be_mistaken_for_an_empty_clean_source() {
    let stream = futures::stream::poll_fn(|_| panic!("first poll failed"));
    let bus = MarketEventBus::new(Box::new(Feed::new(stream)));
    let mut receiver = bus.subscribe_scoped(&[instrument()]).await.unwrap();
    interrupted(&mut receiver).await;
}

#[tokio::test]
async fn normal_exhaustion_drains_prefix_and_remains_clean_for_late_pollers() {
    let (release, ready) = oneshot::channel();
    let first = trade(1);
    let second = trade(2);
    let expected = vec![first.clone(), second.clone()];
    let stream = futures::stream::once(async move {
        ready.await.unwrap();
        first
    })
    .chain(futures::stream::once(async move { second }));
    let bus = MarketEventBus::new(Box::new(Feed::new(stream)));
    let mut a = bus.subscribe_scoped(&[instrument()]).await.unwrap();
    let mut b = bus.subscribe_scoped(&[instrument()]).await.unwrap();
    release.send(()).unwrap();
    for event in expected {
        assert_eq!(a.recv().await.unwrap(), Some(event.clone()));
        assert_eq!(b.recv().await.unwrap(), Some(event));
    }
    for _ in 0..2 {
        assert!(a.recv().await.unwrap().is_none());
        assert!(b.recv().await.unwrap().is_none());
    }
    assert!(bus.subscribe_scoped(&[instrument()]).await.is_err());
}

#[tokio::test]
async fn dropped_unpolled_forwarding_future_marks_interruption_before_ring_closes() {
    let (sender, raw) = broadcast::channel(4);
    let (forwarding, termination) = Forwarding::new(sender);
    let mut receiver = ScopedReceiver::with_termination(raw, scope(), termination.clone());
    let future = forwarding.run(futures::stream::pending().boxed());
    assert_eq!(*termination.borrow(), Termination::Running);
    drop(future);
    assert_eq!(*termination.borrow(), Termination::Interrupted);
    interrupted(&mut receiver).await;
}

#[tokio::test]
async fn abort_while_waiting_for_provider_drains_prefix_then_faults() {
    let (sender, raw) = broadcast::channel(4);
    let (forwarding, termination) = Forwarding::new(sender);
    let mut receiver = ScopedReceiver::with_termination(raw, scope(), termination.clone());
    let first = trade(10);
    let stream = futures::stream::iter([first.clone()]).chain(futures::stream::pending());
    let task = tokio::spawn(forwarding.run(stream.boxed()));
    assert_eq!(receiver.recv().await.unwrap(), Some(first));
    assert_eq!(*termination.borrow(), Termination::Running);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(*termination.borrow(), Termination::Interrupted);
    interrupted(&mut receiver).await;
}

#[tokio::test]
async fn interrupted_buffer_does_not_disguise_a_known_lag() {
    let (sender, raw) = broadcast::channel(1);
    let (forwarding, termination) = Forwarding::new(sender);
    let mut receiver = ScopedReceiver::with_termination(raw, scope(), termination);
    let stream = futures::stream::iter([trade(1), trade(2), trade(3)])
        .chain(futures::stream::poll_fn(|_| panic!("provider stopped")));
    let task = tokio::spawn(forwarding.run(stream.boxed()));
    assert!(task.await.unwrap_err().is_panic());
    for _ in 0..2 {
        assert!(
            receiver
                .recv()
                .await
                .unwrap_err()
                .to_string()
                .contains("lagged by 2")
        );
    }
}

#[tokio::test]
async fn abnormal_close_stream_emits_one_error_then_fused_eof() {
    let (sender, raw) = broadcast::channel(4);
    let (forwarding, termination) = Forwarding::new(sender);
    let receiver = ScopedReceiver::with_termination(raw, scope(), termination);
    let stream = futures::stream::iter([trade(1)])
        .chain(futures::stream::poll_fn(|_| panic!("provider stopped")));
    let task = tokio::spawn(forwarding.run(stream.boxed()));
    assert!(task.await.unwrap_err().is_panic());
    let mut adapted = Box::pin(receiver.into_stream());
    assert!(adapted.next().await.unwrap().is_ok());
    assert!(
        adapted
            .next()
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("interrupted")
    );
    assert!(adapted.next().await.is_none());
    assert!(adapted.next().await.is_none());
}

struct PanickingDrop;

impl futures::Stream for PanickingDrop {
    type Item = MarketEvent;
    fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(None)
    }
}

impl Drop for PanickingDrop {
    fn drop(&mut self) {
        panic!("injected provider destructor panic");
    }
}

#[tokio::test]
async fn provider_destructor_failure_does_not_publish_clean_eof() {
    let (sender, raw) = broadcast::channel(4);
    let (forwarding, termination) = Forwarding::new(sender);
    let mut receiver = ScopedReceiver::with_termination(raw, scope(), termination.clone());
    let task = tokio::spawn(forwarding.run(PanickingDrop.boxed()));
    assert!(task.await.unwrap_err().is_panic());
    assert_eq!(*termination.borrow(), Termination::Interrupted);
    interrupted(&mut receiver).await;
}

#[tokio::test]
async fn unknown_outcome_after_raw_close_is_fail_closed() {
    let (sender, raw) = broadcast::channel(4);
    let (status, termination) = watch::channel(Termination::Running);
    let mut receiver = ScopedReceiver::with_termination(raw, scope(), termination);
    drop(status);
    drop(sender);
    interrupted(&mut receiver).await;
}

#[tokio::test]
async fn runtime_shutdown_is_not_clean_provider_exhaustion() {
    // A runtime owns the real forwarding task. Dropping it on a blocking
    // thread must publish interruption even if no event was ever produced.
    let (sender, raw) = broadcast::channel(4);
    let (forwarding, termination) = Forwarding::new(sender);
    let mut receiver = ScopedReceiver::with_termination(raw, scope(), termination);
    tokio::task::spawn_blocking(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.spawn(forwarding.run(futures::stream::pending().boxed()));
        drop(runtime);
    })
    .await
    .unwrap();
    interrupted(&mut receiver).await;
}
