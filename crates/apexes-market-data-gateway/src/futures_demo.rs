//! Isolated, live-only USD-M demo relay. No Spot route, shared cache,
//! persistence, replay, or reconnection across an unmarked feed gap.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use apexes_core::MarketEvent;
use apexes_market_data::futures_demo_relay::{
    DemoRelayCoverage, DemoRelayScope, MAX_FRAME, NETWORK, NETWORK_HEADER, PATH, PRODUCT,
    PRODUCT_HEADER, SCOPE_HEADER,
};
use apexes_security::BearerToken;
use axum::{
    Router,
    extract::{
        State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::get,
};
use chrono::Utc;
use futures::{StreamExt, stream::BoxStream};
use tokio::sync::{Semaphore, broadcast, watch};
use tokio::time::{Instant, timeout, timeout_at};

const READINESS_PATH: &str = "/futures-demo/readiness";
const RING_CAPACITY: usize = 1024;
const MAX_CLIENTS: usize = 16;
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayPhase {
    Starting,
    Ready,
    Failed,
}

pub struct FuturesDemoRelay {
    scope: DemoRelayScope,
    events: broadcast::Sender<Arc<str>>,
    phase: watch::Sender<RelayPhase>,
    started: AtomicBool,
    clients: Arc<Semaphore>,
}

struct EndOnDrop<'a>(&'a watch::Sender<RelayPhase>);

impl Drop for EndOnDrop<'_> {
    fn drop(&mut self) {
        self.0.send_replace(RelayPhase::Failed);
    }
}

impl FuturesDemoRelay {
    pub fn new(scope: DemoRelayScope) -> Self {
        let (events, _) = broadcast::channel(RING_CAPACITY);
        let (phase, _) = watch::channel(RelayPhase::Starting);
        Self {
            scope,
            events,
            phase,
            started: AtomicBool::new(false),
            clients: Arc::new(Semaphore::new(MAX_CLIENTS)),
        }
    }

    pub fn phase(&self) -> RelayPhase {
        *self.phase.borrow()
    }

    /// A single upstream observation boundary per process. Dropping the
    /// running pump or ending its stream permanently marks it failed.
    pub async fn pump(
        &self,
        mut upstream: BoxStream<'static, MarketEvent>,
    ) -> Result<(), &'static str> {
        if self.started.swap(true, Ordering::AcqRel) {
            return Err("demo relay already started");
        }
        let _end = EndOnDrop(&self.phase);
        let mut coverage = DemoRelayCoverage::new(&self.scope, Instant::now());
        loop {
            let deadline = coverage.deadline();
            if Instant::now() >= deadline {
                return Err("demo upstream coverage expired");
            }
            let event = timeout_at(deadline, upstream.next())
                .await
                .map_err(|_| "demo upstream coverage expired")?
                .ok_or("demo upstream observation boundary ended")?;
            let now = Instant::now();
            coverage.accept(&event, now, Utc::now().timestamp_millis())?;
            let raw =
                serde_json::to_string(&event).map_err(|_| "demo relay serialization failed")?;
            if raw.len() > MAX_FRAME {
                return Err("demo relay frame exceeds limit");
            }
            if self.phase() == RelayPhase::Starting && coverage.ready(now) {
                self.phase.send_replace(RelayPhase::Ready);
            }
            // No clients yet is normal. Lagging clients receive an explicit
            // broadcast lag error and are disconnected, not silently skipped.
            let _ = self.events.send(Arc::from(raw));
        }
    }

    pub fn router(self: Arc<Self>, token: Arc<BearerToken>) -> Router {
        Router::new()
            .route(PATH, get(upgrade))
            .route("/futures-demo/healthz", get(health))
            .route(READINESS_PATH, get(readiness))
            .with_state(self)
            .route_layer(axum::middleware::from_fn_with_state(
                token,
                apexes_security::require_bearer,
            ))
    }
}

async fn health(State(relay): State<Arc<FuturesDemoRelay>>) -> StatusCode {
    if relay.phase() == RelayPhase::Ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

fn scoped_response(scope: &DemoRelayScope, mut response: Response) -> Response {
    let scope = scope.header();
    for (name, value) in [
        (NETWORK_HEADER, NETWORK),
        (PRODUCT_HEADER, PRODUCT),
        (SCOPE_HEADER, scope.as_str()),
    ] {
        response
            .headers_mut()
            .insert(name, value.parse().expect("validated relay identity"));
    }
    response
}

/// Read-only phase report for exactly the authenticated selected scope.
/// This is not a stream subscription or an execution-admission decision.
async fn readiness(
    State(relay): State<Arc<FuturesDemoRelay>>,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    if uri.query().is_some() || !relay.scope.matches_headers(&headers) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let status = if relay.phase() == RelayPhase::Ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let mut response = scoped_response(&relay.scope, status.into_response());
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    response.headers_mut().insert(
        axum::http::header::CONTENT_LENGTH,
        axum::http::HeaderValue::from_static("0"),
    );
    response
}

async fn upgrade(
    State(relay): State<Arc<FuturesDemoRelay>>,
    uri: Uri,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    if uri.query().is_some() || !relay.scope.matches_headers(&headers) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let receiver = relay.events.subscribe();
    let phase = relay.phase.subscribe();
    if *phase.borrow() != RelayPhase::Ready {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let Ok(permit) = relay.clients.clone().try_acquire_owned() else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    let response = ws
        .max_frame_size(MAX_FRAME)
        .max_message_size(MAX_FRAME)
        .on_upgrade(move |socket| async move {
            let _permit = permit;
            forward(socket, receiver, phase).await;
        });
    scoped_response(&relay.scope, response)
}

async fn forward(
    mut socket: WebSocket,
    mut receiver: broadcast::Receiver<Arc<str>>,
    mut phase: watch::Receiver<RelayPhase>,
) {
    loop {
        if *phase.borrow() != RelayPhase::Ready {
            break;
        }
        tokio::select! {
            biased;
            change = phase.changed() => {
                if change.is_err() || *phase.borrow() != RelayPhase::Ready {
                    break;
                }
            }
            incoming = socket.recv() => {
                // Axum automatically replies to Ping. Other client data is
                // not part of this read-only market wire protocol.
                if !matches!(incoming, Some(Ok(Message::Ping(_) | Message::Pong(_)))) {
                    break;
                }
            }
            event = receiver.recv() => {
                let Ok(raw) = event else { break };
                if !matches!(timeout(WRITE_TIMEOUT, socket.send(Message::Text(raw.as_ref().into()))).await, Ok(Ok(()))) {
                    break;
                }
            }
        }
    }
    let _ = timeout(Duration::from_secs(1), socket.send(Message::Close(None))).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{
        AssetClass, Instrument, MarkPriceUpdate, MarketDataProvider, MarketType, Side, Tick,
        TradeEvent, Venue,
    };
    use apexes_market_data::futures_demo_relay::BinanceFuturesDemoRelayProvider;
    use futures::stream;
    use rust_decimal_macros::dec;
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;
    use tokio_tungstenite::connect_async;
    use tokio_tungstenite::tungstenite::{Error, client::IntoClientRequest};

    const TOKEN: &str = "futures-demo-loopback-test-token-0123456789";

    fn instrument() -> Instrument {
        Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.1),
            dec!(0.001),
            dec!(1),
        )
        .unwrap()
    }

    fn relay() -> Arc<FuturesDemoRelay> {
        Arc::new(FuturesDemoRelay::new(
            DemoRelayScope::from_instruments(&[instrument()]).unwrap(),
        ))
    }

    fn observations(id: u64) -> [MarketEvent; 3] {
        let timestamp = Utc::now();
        [
            MarketEvent::Trade(TradeEvent {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                timestamp,
                price: dec!(10),
                quantity: dec!(1),
                side: Some(Side::Buy),
                trade_id: Some(format!("agg:{id}")),
            }),
            MarketEvent::Tick(Tick {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                timestamp,
                bid_price: dec!(10),
                ask_price: dec!(11),
                bid_size: dec!(1),
                ask_size: dec!(1),
            }),
            MarketEvent::MarkPrice(MarkPriceUpdate {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                timestamp,
                mark_price: dec!(10),

                funding: None,
            }),
        ]
    }

    fn pump(
        relay: Arc<FuturesDemoRelay>,
    ) -> (
        mpsc::Sender<MarketEvent>,
        tokio::task::JoinHandle<Result<(), &'static str>>,
    ) {
        let (tx, rx) = mpsc::channel(16);
        let upstream = stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|event| (event, rx))
        })
        .boxed();
        let task = tokio::spawn(async move { relay.pump(upstream).await });
        (tx, task)
    }

    async fn ready(relay: &FuturesDemoRelay) {
        let mut phase = relay.phase.subscribe();
        timeout(
            Duration::from_secs(2),
            phase.wait_for(|p| *p == RelayPhase::Ready),
        )
        .await
        .unwrap()
        .unwrap();
    }

    async fn serve(relay: Arc<FuturesDemoRelay>) -> (u16, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let app = relay.router(Arc::new(BearerToken::new(TOKEN)));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (port, server)
    }

    fn request(
        port: u16,
        path: &str,
        token: &str,
        network: &str,
        product: &str,
        scope: &str,
    ) -> tokio_tungstenite::tungstenite::handshake::client::Request {
        let mut request = format!("ws://127.0.0.1:{port}{path}")
            .into_client_request()
            .unwrap();
        request
            .headers_mut()
            .insert("authorization", format!("Bearer {token}").parse().unwrap());
        for (k, v) in [
            (NETWORK_HEADER, network),
            (PRODUCT_HEADER, product),
            (SCOPE_HEADER, scope),
        ] {
            request.headers_mut().insert(k, v.parse().unwrap());
        }
        request
    }

    async fn refused(
        request: tokio_tungstenite::tungstenite::handshake::client::Request,
        code: u16,
    ) {
        let error = connect_async(request).await.unwrap_err();
        match error {
            Error::Http(response) => assert_eq!(response.status().as_u16(), code),
            other => panic!("unexpected handshake error: {other}"),
        }
    }

    #[tokio::test]
    async fn matching_consumer_receives_events_and_ends_on_upstream_close() {
        let relay = relay();
        let (tx, pump) = pump(relay.clone());
        for event in observations(1) {
            tx.send(event).await.unwrap();
        }
        ready(&relay).await;
        let (port, server) = serve(relay.clone()).await;
        let provider = BinanceFuturesDemoRelayProvider::new(port, TOKEN.into()).unwrap();
        let mut stream = provider.subscribe(&[instrument()]).await.unwrap();
        let expected = observations(2);
        for event in &expected {
            tx.send(event.clone()).await.unwrap();
        }
        for event in expected {
            assert_eq!(
                timeout(Duration::from_secs(2), stream.next())
                    .await
                    .unwrap(),
                Some(event)
            );
        }
        drop(tx);
        assert!(pump.await.unwrap().is_err());
        assert_eq!(relay.phase(), RelayPhase::Failed);
        assert!(
            timeout(Duration::from_secs(2), stream.next())
                .await
                .unwrap()
                .is_none()
        );
        server.abort();
    }

    #[tokio::test]
    async fn startup_requires_complete_coverage_and_rejects_legacy_spot_route() {
        let relay = relay();
        let (port, server) = serve(relay.clone()).await;
        let valid = || request(port, PATH, TOKEN, NETWORK, PRODUCT, "BTCUSDT");
        refused(valid(), 503).await;
        let (tx, pump) = pump(relay.clone());
        let [trade, tick, mark] = observations(1);
        tx.send(trade).await.unwrap();
        tx.send(tick).await.unwrap();
        refused(valid(), 503).await;
        tx.send(mark).await.unwrap();
        ready(&relay).await;
        refused(
            request(port, "/market", TOKEN, "testnet", PRODUCT, "BTCUSDT"),
            404,
        )
        .await;
        refused(
            request(port, PATH, TOKEN, "testnet", PRODUCT, "BTCUSDT"),
            400,
        )
        .await;
        refused(request(port, PATH, TOKEN, NETWORK, "spot", "BTCUSDT"), 400).await;
        refused(request(port, PATH, TOKEN, NETWORK, PRODUCT, "ETHUSDT"), 400).await;
        refused(
            request(port, PATH, "wrong", NETWORK, PRODUCT, "BTCUSDT"),
            401,
        )
        .await;
        refused(
            request(
                port,
                &format!("{PATH}?replay_from=old"),
                TOKEN,
                NETWORK,
                PRODUCT,
                "BTCUSDT",
            ),
            400,
        )
        .await;
        drop(tx);
        assert!(pump.await.unwrap().is_err());
        refused(valid(), 503).await;
        server.abort();
    }

    #[tokio::test]
    async fn scoped_readiness_reports_only_matching_authenticated_scope() {
        let relay = relay();
        let (port, server) = serve(relay.clone()).await;
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        let request = || {
            client
                .get(format!("http://127.0.0.1:{port}{READINESS_PATH}"))
                .bearer_auth(TOKEN)
                .header(NETWORK_HEADER, NETWORK)
                .header(PRODUCT_HEADER, PRODUCT)
                .header(SCOPE_HEADER, "BTCUSDT")
        };
        async fn assert_report(response: reqwest::Response, status: u16) {
            assert_eq!(response.status().as_u16(), status);
            for (name, value) in [
                (NETWORK_HEADER, NETWORK),
                (PRODUCT_HEADER, PRODUCT),
                (SCOPE_HEADER, "BTCUSDT"),
                ("cache-control", "no-store"),
                ("content-length", "0"),
            ] {
                let mut values = response.headers().get_all(name).iter();
                assert_eq!(values.next().unwrap(), value);
                assert!(values.next().is_none());
            }
            assert!(response.bytes().await.unwrap().is_empty());
        }
        assert_report(request().send().await.unwrap(), 503).await;
        let (tx, pump) = pump(relay.clone());
        let [trade, tick, mark] = observations(1);
        tx.send(trade).await.unwrap();
        tx.send(tick).await.unwrap();
        assert_report(request().send().await.unwrap(), 503).await;
        tx.send(mark).await.unwrap();
        ready(&relay).await;
        assert_report(request().send().await.unwrap(), 200).await;

        for bad in [
            request().header(SCOPE_HEADER, "BTCUSDT"),
            request().header(PRODUCT_HEADER, "spot"),
            request().query(&[("scope", "BTCUSDT")]),
            client
                .get(format!("http://127.0.0.1:{port}{READINESS_PATH}"))
                .bearer_auth(TOKEN),
            client
                .get(format!("http://127.0.0.1:{port}{READINESS_PATH}"))
                .bearer_auth(TOKEN)
                .header(NETWORK_HEADER, NETWORK)
                .header(PRODUCT_HEADER, PRODUCT)
                .header(SCOPE_HEADER, "ETHUSDT"),
        ] {
            let response = bad.send().await.unwrap();
            assert_eq!(response.status().as_u16(), 400);
            assert!(!response.headers().contains_key(SCOPE_HEADER));
        }
        let response = client
            .get(format!("http://127.0.0.1:{port}{READINESS_PATH}"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), 401);
        assert!(!response.headers().contains_key(SCOPE_HEADER));
        drop(tx);
        assert!(pump.await.unwrap().is_err());
        assert_report(request().send().await.unwrap(), 503).await;
        server.abort();
    }

    #[tokio::test]
    async fn foreign_event_permanently_fails_relay() {
        let relay = relay();
        let (tx, pump) = pump(relay.clone());
        let mut bad = observations(1)[0].clone();
        if let MarketEvent::Trade(t) = &mut bad {
            t.symbol = "ETHUSDT".into();
        }
        tx.send(bad).await.unwrap();
        assert!(pump.await.unwrap().is_err());
        assert_eq!(relay.phase(), RelayPhase::Failed);
        assert!(relay.pump(stream::empty().boxed()).await.is_err());
    }

    #[tokio::test]
    async fn cancelling_pump_marks_boundary_failed() {
        let relay = relay();
        let (_tx, pump) = pump(relay.clone());
        // Ensure pump has started before aborting it.
        timeout(Duration::from_secs(2), async {
            while !relay.started.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        pump.abort();
        let _ = pump.await;
        assert_eq!(relay.phase(), RelayPhase::Failed);
    }
}
