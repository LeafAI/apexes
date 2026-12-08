// Regressions at the paper runner's real shared event-loop boundary.
#[derive(Clone, Default)]
struct TraceStrategy(Arc<Mutex<Vec<MarketEvent>>>);

impl Strategy for TraceStrategy {
    fn on_market_event(&mut self, event: &MarketEvent, _ctx: &StrategyContext) -> Vec<OrderIntent> {
        self.0.lock().unwrap().push(event.clone());
        vec![]
    }
}

fn trade_with_id(id: u32) -> MarketEvent {
    let MarketEvent::Trade(mut trade) = sample_events().pop().unwrap() else {
        unreachable!()
    };
    trade.trade_id = Some(id.to_string());
    trade.timestamp += chrono::Duration::milliseconds(i64::from(id));
    MarketEvent::Trade(trade)
}

fn foreign_trade(venue: Venue, symbol: &str) -> MarketEvent {
    let MarketEvent::Trade(mut trade) = trade_with_id(99) else {
        unreachable!()
    };
    trade.venue = venue;
    trade.symbol = symbol.into();
    MarketEvent::Trade(trade)
}

#[tokio::test]
async fn shared_bus_lag_is_failure_not_a_partial_success_report() {
    let events = (0..8).map(trade_with_id).collect::<Vec<_>>();
    let bus = MarketEventBus::new_with_capacity(Box::new(MockMarketDataProvider { events }), 1);
    let strategy = TraceStrategy::default();
    let trace = strategy.0.clone();
    let (_stop, rx) = oneshot::channel();
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        run_paper_trading(base_config(), &Registry::new(), &bus, strategy, rx),
    )
    .await
    .unwrap();
    assert!(
        result
            .err()
            .unwrap()
            .to_string()
            .contains("lagged by 7 observations")
    );
    assert!(trace.lock().unwrap().is_empty());
}

#[tokio::test]
async fn bus_foreign_observation_never_delivers_retained_suffix() {
    for foreign in [
        foreign_trade(Venue::Okx, "BTCUSDT"),
        foreign_trade(Venue::Binance, "ETHUSDT"),
    ] {
        let first = trade_with_id(1);
        let events = vec![first.clone(), foreign, trade_with_id(2)];
        let bus = MarketEventBus::new(Box::new(MockMarketDataProvider { events }));
        let strategy = TraceStrategy::default();
        let trace = strategy.0.clone();
        let (_stop, rx) = oneshot::channel();
        let result = run_paper_trading(base_config(), &Registry::new(), &bus, strategy, rx).await;
        assert!(result.err().unwrap().to_string().contains("out-of-scope"));
        assert_eq!(*trace.lock().unwrap(), vec![first]);
    }
}

#[tokio::test]
async fn clean_bus_eof_delivers_all_events_in_order() {
    let events = (0..5).map(trade_with_id).collect::<Vec<_>>();
    let bus = MarketEventBus::new(Box::new(MockMarketDataProvider {
        events: events.clone(),
    }));
    let strategy = TraceStrategy::default();
    let trace = strategy.0.clone();
    let (_stop, rx) = oneshot::channel();
    assert!(
        run_paper_trading(base_config(), &Registry::new(), &bus, strategy, rx)
            .await
            .is_ok()
    );
    assert_eq!(*trace.lock().unwrap(), events);
}

#[tokio::test]
async fn direct_source_error_stops_polling_and_preserves_exact_error() {
    let first = trade_with_id(1);
    let error = ApexesError::ConnectionFailed {
        reason: "selected feed ended with a known gap".into(),
        source_detail: None,
    };
    let polled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = polled.clone();
    let stream = futures::stream::iter(vec![
        Ok(first.clone()),
        Err(error.clone()),
        Ok(trade_with_id(2)),
    ])
    .inspect(move |_| {
        observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    });
    let strategy = TraceStrategy::default();
    let trace = strategy.0.clone();
    let (_stop, rx) = oneshot::channel();
    let result =
        run_paper_trading_from_stream(base_config(), &Registry::new(), stream, strategy, rx).await;
    assert_eq!(result.err(), Some(error));
    assert_eq!(*trace.lock().unwrap(), vec![first]);
    assert_eq!(polled.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[tokio::test]
async fn direct_source_foreign_event_stops_before_suffix() {
    let first = trade_with_id(1);
    let strategy = TraceStrategy::default();
    let trace = strategy.0.clone();
    let (_stop, rx) = oneshot::channel();
    let result = run_paper_trading_from_stream(
        base_config(),
        &Registry::new(),
        futures::stream::iter(vec![
            Ok(first.clone()),
            Ok(foreign_trade(Venue::Binance, "FOREIGN")),
            Ok(trade_with_id(2)),
        ]),
        strategy,
        rx,
    )
    .await;
    assert!(
        result
            .err()
            .unwrap()
            .to_string()
            .contains("instrument mismatch")
    );
    assert_eq!(*trace.lock().unwrap(), vec![first]);
}

#[tokio::test]
async fn finite_prefix_admission_checks_entire_scope_before_callbacks() {
    let strategy = TraceStrategy::default();
    let trace = strategy.0.clone();
    let (_stop, rx) = oneshot::channel();
    let result = run_paper_trading_from_events(
        base_config(),
        &Registry::new(),
        vec![trade_with_id(1), foreign_trade(Venue::Okx, "BTCUSDT")],
        strategy,
        rx,
    )
    .await;
    assert!(result.is_err());
    assert!(trace.lock().unwrap().is_empty());
}

fn invalid_scopes() -> Vec<Vec<Instrument>> {
    let first = btc_usdt_instrument();
    let mut perpetual = first.clone();
    perpetual.asset_class = AssetClass::Perpetual;
    let mut wrong_market = first.clone();
    wrong_market.market_type = MarketType::UsEquity;
    let mut blank = first.clone();
    blank.symbol = " ".into();
    let mut long = first.clone();
    long.symbol = "x".repeat(129);
    vec![
        vec![],
        vec![first.clone(), first.clone()],
        vec![first, perpetual],
        vec![wrong_market],
        vec![blank],
        vec![long],
    ]
}

#[tokio::test]
async fn invalid_scope_refuses_bus_before_subscribing() {
    for scope in invalid_scopes() {
        let provider = apexes_message_bus::test_support::MockMarketDataProvider::new();
        let handle = provider.handle();
        let bus = MarketEventBus::new(Box::new(provider));
        let mut config = base_config();
        config.instruments = scope;
        let (_stop, rx) = oneshot::channel();
        let strategy = TraceStrategy::default();
        let trace = strategy.0.clone();
        let result = run_paper_trading(config, &Registry::new(), &bus, strategy, rx).await;
        assert!(result.is_err());
        assert_eq!(handle.subscribe_call_count(), 0);
        assert!(trace.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn invalid_scope_refuses_direct_stream_without_polling() {
    for scope in invalid_scopes() {
        let mut config = base_config();
        config.instruments = scope;
        let strategy = TraceStrategy::default();
        let trace = strategy.0.clone();
        let (_stop, rx) = oneshot::channel();
        let stream = futures::stream::poll_fn(
            |_| -> std::task::Poll<Option<Result<MarketEvent, ApexesError>>> {
                panic!("invalid selection polled its stream")
            },
        );
        assert!(
            run_paper_trading_from_stream(config, &Registry::new(), stream, strategy, rx)
                .await
                .is_err()
        );
        assert!(trace.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn invalid_scope_refuses_finite_prefix_before_callbacks() {
    for scope in invalid_scopes() {
        let mut config = base_config();
        config.instruments = scope;
        let strategy = TraceStrategy::default();
        let trace = strategy.0.clone();
        let (_stop, rx) = oneshot::channel();
        assert!(
            run_paper_trading_from_events(
                config,
                &Registry::new(),
                vec![trade_with_id(1)],
                strategy,
                rx
            )
            .await
            .is_err()
        );
        assert!(trace.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn same_symbol_distinct_venue_scope_remains_admissible_to_wire_gate() {
    let first = btc_usdt_instrument();
    let mut second = first.clone();
    second.venue = Venue::Okx;
    let scope = MarketEventScope::new(&[first, second]).unwrap();
    assert!(scope.admits(&trade_with_id(1)));
    assert!(scope.admits(&foreign_trade(Venue::Okx, "BTCUSDT")));
    assert!(!scope.admits(&foreign_trade(Venue::Coinbase, "BTCUSDT")));
}

#[tokio::test]
async fn preflight_source_future_not_polled_after_invalid_scope() {
    let mut config = base_config();
    config.instruments.clear();
    let (_stop, rx) = oneshot::channel();
    let source = async {
        panic!("invalid configuration invoked source future");
        #[allow(unreachable_code)]
        Ok(futures::stream::empty::<Result<MarketEvent, ApexesError>>())
    };
    assert!(
        run_fallible_paper_source(
            config,
            &Registry::new(),
            source,
            TraceStrategy::default(),
            rx,
            None,
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn bus_stop_releases_scoped_receiver_without_secondary_task() {
    let provider = apexes_message_bus::test_support::MockMarketDataProvider::new();
    let handle = provider.handle();
    let bus = MarketEventBus::new(Box::new(provider));
    let selected = vec![btc_usdt_instrument()];
    let witness = bus.subscribe(&selected).await.unwrap();
    let (stop, rx) = oneshot::channel();
    stop.send(()).unwrap();
    let strategy = TraceStrategy::default();
    let trace = strategy.0.clone();
    assert!(
        run_paper_trading(base_config(), &Registry::new(), &bus, strategy, rx)
            .await
            .is_ok()
    );
    assert!(trace.lock().unwrap().is_empty());
    assert_eq!(handle.subscribe_call_count(), 1);
    assert_eq!(witness.sender_strong_count(), 1);
}

struct InterruptedPaperProvider(Vec<MarketEvent>);

#[async_trait]
impl MarketDataProvider for InterruptedPaperProvider {
    async fn subscribe(
        &self,
        _: &[Instrument],
    ) -> Result<futures::stream::BoxStream<'static, MarketEvent>, ApexesError> {
        use futures::StreamExt;
        Ok(futures::stream::iter(self.0.clone())
            .chain(futures::stream::poll_fn(|_| {
                panic!("injected paper source interruption")
            }))
            .boxed())
    }
}

#[tokio::test]
async fn paper_forwarding_interruption_cannot_return_a_success_report() {
    let events = (0..2).map(trade_with_id).collect::<Vec<_>>();
    let bus = MarketEventBus::new(Box::new(InterruptedPaperProvider(events.clone())));
    let strategy = TraceStrategy::default();
    let trace = strategy.0.clone();
    let (_stop, rx) = oneshot::channel();
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        run_paper_trading(base_config(), &Registry::new(), &bus, strategy, rx),
    )
    .await
    .unwrap();
    assert!(
        result
            .err()
            .unwrap()
            .to_string()
            .contains("forwarding task interrupted")
    );
    assert_eq!(*trace.lock().unwrap(), events);
}
