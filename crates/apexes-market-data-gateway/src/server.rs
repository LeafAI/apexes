//! `axum` app exposing `GET /market` -- upgrades to a WebSocket,
//! optionally replays history first (if `?replay_from=<RFC3339>` is
//! present, via [`crate::replay::replay_since`]), then forwards live
//! events from [`Gateway::subscribe`] as JSON text frames, matching
//! `apexes-ui`'s existing `/ws` (13a) frame format exactly (bare
//! `serde_json::to_string(&event)`, no envelope -- see `protocol.rs`).
//!
//! Deviation from this task's brief pseudocode: [`build_app`] also
//! takes `instruments`, not just `gateway`/`storage_reader`. The
//! brief's stub signature omitted it, but [`crate::replay::replay_since`]
//! genuinely needs to know which instruments to query (there is no way
//! to recover that list from `Gateway` itself -- it does not expose
//! the instrument set it was `connect`ed with). This mirrors
//! `apexes-ui`'s own `build_app(bus, instruments)` precedent
//! (`crates/apexes-ui/src/server.rs`), which takes the identical extra
//! parameter for the identical reason.
//!
//! Ordering guarantee for a `replay_from` client (no lost/duplicated-
//! out-of-order events at the replay/live seam): this handler calls
//! `Gateway::subscribe()` to obtain a live broadcast receiver BEFORE
//! issuing the (async, potentially slow) `replay_since` query. Any
//! live event published while the replay query is in flight is
//! therefore already buffered in that receiver's ring buffer (up to
//! its capacity) rather than lost, and is forwarded, in order, right
//! after the replayed history finishes sending. Per the design spec
//! (§3.2), a handful of duplicate or slightly-early events across this
//! seam is an accepted tradeoff -- clients dedupe by `(symbol,
//! timestamp)` -- not a defect.

use crate::gateway::Gateway;
use crate::replay::replay_since;
use crate::session_audit::{SessionAudit, SessionEnd};
use apexes_core::Instrument;
use apexes_storage::StorageReader;
use axum::Router;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, Request, State};
use axum::http::header;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use chrono::{DateTime, Utc};
use futures::{SinkExt, StreamExt};
use serde::Deserialize;
use std::sync::Arc;

#[derive(Clone)]
struct AppState {
    gateway: Arc<Gateway>,
    storage_reader: Option<Arc<StorageReader>>,
    instruments: Arc<Vec<Instrument>>,
    network: Option<Arc<str>>,
    session_audit: Option<Arc<apexes_security::AuditLog>>,
    session_actor: &'static str,
}

/// Optional query parameters accepted by `GET /market`. `replay_from`
/// deserializes an RFC 3339 timestamp string (chrono's `serde` feature
/// parses `DateTime<Utc>` in RFC 3339 form by default) -- absent means
/// "no replay, live forwarding only".
#[derive(Debug, Deserialize)]
struct MarketQuery {
    replay_from: Option<DateTime<Utc>>,
}

/// Builds the `axum::Router` this crate's `main.rs` serves. Callers
/// are responsible for binding a listener and calling `axum::serve`
/// themselves -- this function's only job is producing the router, so
/// it stays testable without a real network bind (mirroring
/// `apexes-ui`'s own `build_app` precedent). `storage_reader: None`
/// disables replay entirely: a client that supplies `?replay_from=`
/// against a gateway with no persistence configured gets its
/// connection closed gracefully (see `handle_socket`) rather than a
/// panic.
pub fn build_app(
    gateway: Arc<Gateway>,
    storage_reader: Option<Arc<StorageReader>>,
    instruments: Vec<Instrument>,
) -> Router {
    build_app_secured(gateway, storage_reader, instruments, None)
}

/// Like [`build_app`], but when `token` is `Some`, `/market` requires
/// `Authorization: Bearer <token>`.
pub fn build_app_secured(
    gateway: Arc<Gateway>,
    storage_reader: Option<Arc<StorageReader>>,
    instruments: Vec<Instrument>,
    token: Option<Arc<apexes_security::BearerToken>>,
) -> Router {
    build_app_for_network(gateway, storage_reader, instruments, token, None)
}

/// Header carrying the Binance network a gateway serves (`mainnet` /
/// `testnet`) on the `/market` upgrade response, so an engine can refuse a
/// gateway running on a different network than its own.
pub const NETWORK_HEADER: &str = "x-apexes-network";

/// Like [`build_app_secured`], additionally announcing `network` in the
/// [`NETWORK_HEADER`] response header of every `/market` upgrade.
pub fn build_app_for_network(
    gateway: Arc<Gateway>,
    storage_reader: Option<Arc<StorageReader>>,
    instruments: Vec<Instrument>,
    token: Option<Arc<apexes_security::BearerToken>>,
    network: Option<String>,
) -> Router {
    build_app_with_metrics(gateway, storage_reader, instruments, token, network, None)
}

/// Opt in to a separate bearer-protected metrics route. With no metrics
/// token the route is absent, even when market access is unauthenticated.
pub fn build_app_with_metrics(
    gateway: Arc<Gateway>,
    storage_reader: Option<Arc<StorageReader>>,
    instruments: Vec<Instrument>,
    token: Option<Arc<apexes_security::BearerToken>>,
    network: Option<String>,
    metrics_token: Option<Arc<apexes_security::BearerToken>>,
) -> Router {
    build_app_with_access_audit(
        gateway,
        storage_reader,
        instruments,
        token,
        network,
        metrics_token,
        None,
    )
}

/// Opt in to gateway request audit without changing access policy.
pub fn build_app_with_access_audit(
    gateway: Arc<Gateway>,
    storage_reader: Option<Arc<StorageReader>>,
    instruments: Vec<Instrument>,
    token: Option<Arc<apexes_security::BearerToken>>,
    network: Option<String>,
    metrics_token: Option<Arc<apexes_security::BearerToken>>,
    audit: Option<Arc<apexes_security::AuditLog>>,
) -> Router {
    let metrics_gateway = Arc::clone(&gateway);
    let state = AppState {
        gateway,
        storage_reader,
        instruments: Arc::new(instruments),
        network: network.map(Arc::from),
        session_audit: audit.clone(),
        session_actor: if token.is_some() {
            "market-shared"
        } else {
            "anonymous"
        },
    };
    let market = Router::new()
        .route("/market", get(market_handler))
        .with_state(state);
    let market = access_layer(market, token, audit.clone(), "market");
    let app = market.route("/healthz", get(|| async { "ok\n" }));
    if let Some(token) = metrics_token {
        let metrics = Router::new()
            .route("/metrics", get(metrics_handler))
            .with_state(metrics_gateway);
        app.merge(access_layer(metrics, Some(token), audit, "metrics"))
    } else {
        app
    }
}

#[derive(Clone)]
struct AccessState {
    token: Option<Arc<apexes_security::BearerToken>>,
    audit: Arc<apexes_security::AuditLog>,
    route: &'static str,
}

pub(crate) fn access_layer(
    router: Router,
    token: Option<Arc<apexes_security::BearerToken>>,
    audit: Option<Arc<apexes_security::AuditLog>>,
    route: &'static str,
) -> Router {
    if let Some(audit) = audit {
        router.route_layer(axum::middleware::from_fn_with_state(
            AccessState {
                token,
                audit,
                route,
            },
            audit_access,
        ))
    } else if let Some(token) = token {
        router.route_layer(axum::middleware::from_fn_with_state(
            token,
            apexes_security::require_bearer,
        ))
    } else {
        router
    }
}

async fn audit_access(State(state): State<AccessState>, request: Request, next: Next) -> Response {
    let authorized = state
        .token
        .as_ref()
        .is_none_or(|token| token.check_headers(request.headers()));
    let actor = match (authorized, state.token.is_some(), state.route) {
        (false, _, _) => "denied",
        (true, false, _) => "anonymous",
        (true, true, "market") => "market-shared",
        (true, true, "dex-history") => "dex-history-shared",
        (true, true, "dex-live") => "dex-live-shared",
        (true, true, _) => "metrics-shared",
    };
    let response = if authorized {
        next.run(request).await
    } else {
        tracing::warn!(
            route = state.route,
            "rejected request: missing/invalid bearer token"
        );
        apexes_security::unauthorized()
    };
    let detail = serde_json::json!({
        "route": state.route,
        "authorized": authorized,
        "status": response.status().as_u16(),
    });
    if let Err(error) = tokio::task::spawn_blocking(move || {
        state.audit.record(actor, "gateway_access", detail);
    })
    .await
    {
        tracing::error!(?error, "gateway audit task failed");
    }
    response
}

async fn metrics_handler(State(gateway): State<Arc<Gateway>>) -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        gateway.metrics().render() + &apexes_telemetry::trace::render_export_metrics(),
    )
}

async fn market_handler(
    ws: WebSocketUpgrade,
    Query(query): Query<MarketQuery>,
    State(state): State<AppState>,
) -> impl IntoResponse {
    let network = state.network.clone();
    let mut response = ws.on_upgrade(move |socket| handle_socket(socket, query, state));
    if let Some(value) = network.as_deref().and_then(|n| n.parse().ok()) {
        response.headers_mut().insert(NETWORK_HEADER, value);
    }
    response
}

async fn handle_socket(socket: WebSocket, query: MarketQuery, state: AppState) {
    let _client_guard = state.gateway.metrics().client_guard();
    let session = state.session_audit.as_ref().map(|audit| {
        SessionAudit::new(
            audit.clone(),
            state.session_actor,
            query.replay_from.is_some(),
        )
    });
    // Subscribe before the audit sync so events arriving during it remain
    // buffered exactly as during a replay query.
    let (snapshots, receiver) = if query.replay_from.is_some() {
        (Vec::new(), state.gateway.subscribe())
    } else {
        state.gateway.subscribe_with_snapshots().await
    };
    if let Some(session) = &session {
        session.record("gateway_session_open", None).await;
    }
    let reason = forward_socket(socket, query, state, snapshots, receiver).await;
    if let Some(session) = session {
        session.record("gateway_session_close", Some(reason)).await;
    }
}

async fn forward_socket(
    socket: WebSocket,
    query: MarketQuery,
    state: AppState,
    snapshots: Vec<apexes_core::MarketEvent>,
    receiver: tokio::sync::broadcast::Receiver<apexes_core::MarketEvent>,
) -> SessionEnd {
    let (mut sender, mut incoming) = socket.split();
    for snapshot in snapshots {
        if let Err(reason) = send_event(&mut sender, &snapshot).await {
            return reason;
        }
    }

    if let Some(replay_from) = query.replay_from {
        let Some(reader) = state.storage_reader.as_ref() else {
            tracing::warn!(
                "apexes-market-data-gateway server: client requested ?replay_from= but no \
                 persistence/StorageReader is configured on this gateway, closing socket"
            );
            close_gracefully(&mut sender).await;
            return SessionEnd::ReplayUnavailable;
        };

        let replayed = match replay_since(reader, &state.instruments, replay_from).await {
            Ok(events) => events,
            Err(error) => {
                tracing::warn!(
                    ?error,
                    "apexes-market-data-gateway server: replay_since failed, closing socket"
                );
                close_gracefully(&mut sender).await;
                return SessionEnd::ReplayFailed;
            }
        };

        for event in replayed {
            if let Err(reason) = send_event(&mut sender, &event).await {
                return reason;
            }
        }
    }

    // A lagged connection has lost part of its market history. Close
    // rather than silently forwarding the suffix as a continuous stream.
    let mut receiver = receiver;
    loop {
        let received = tokio::select! {
            received = receiver.recv() => received,
            frame = incoming.next() => {
                match frame {
                    Some(Ok(Message::Ping(_))) => {
                        // Tungstenite queues the automatic Pong while reading.
                        if sender.flush().await.is_err() { return SessionEnd::SendFailed; }
                    }
                    Some(Ok(Message::Close(_))) => return SessionEnd::PeerClose,
                    Some(Err(_)) => return SessionEnd::ReceiveFailed,
                    None => return SessionEnd::PeerEof,
                    _ => {}
                }
                continue;
            }
        };
        match received {
            Ok(event) => {
                if let Err(reason) = send_event(&mut sender, &event).await {
                    return reason;
                }
            }
            Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                state.gateway.metrics().lagged(skipped);
                tracing::warn!(
                    skipped,
                    "market data client lagged; closing to force recovery"
                );
                close_gracefully(&mut sender).await;
                return SessionEnd::Lagged;
            }
            Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                close_gracefully(&mut sender).await;
                return SessionEnd::SourceClosed;
            }
        }
    }
}

/// Sends a real WebSocket Close frame before returning, so the client
/// sees a clean protocol-level close (not a bare TCP reset, which
/// `tokio-tungstenite` clients on the other end surface as
/// `Protocol(ResetWithoutClosingHandshake)`) -- used by
/// `handle_socket`'s "no persistence configured" / "replay query
/// failed" early-return paths. Ignores a send failure here (the
/// client may have already disconnected) since there is nothing
/// further to do either way.
async fn close_gracefully(sender: &mut futures::stream::SplitSink<WebSocket, Message>) {
    let _ = sender.send(Message::Close(None)).await;
}

/// Serializes `event` as a bare JSON text frame and sends it.
/// Returns a fixed termination reason if the send failed or
/// serialization failed, in which case the caller should stop
/// forwarding to this socket -- matching `apexes-ui::server`'s own
/// "send failure = client disconnected, stop the loop" convention.
async fn send_event(
    sender: &mut futures::stream::SplitSink<WebSocket, Message>,
    event: &apexes_core::MarketEvent,
) -> Result<(), SessionEnd> {
    let json = match serde_json::to_string(event) {
        Ok(json) => json,
        Err(error) => {
            tracing::warn!(
                ?error,
                "apexes-market-data-gateway server: failed to serialize MarketEvent, closing"
            );
            return Err(SessionEnd::SerializationFailed);
        }
    };
    if sender.send(Message::Text(json.into())).await.is_err() {
        tracing::info!(
            "apexes-market-data-gateway server: client disconnected, stopping forward loop"
        );
        return Err(SessionEnd::SendFailed);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{AssetClass, MarketType, Venue};
    use apexes_message_bus::test_support::MockMarketDataProvider;
    use rust_decimal_macros::dec;

    fn btc_usdt() -> Instrument {
        Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".to_string()),
            Some("USDT".to_string()),
            dec!(0.01),
            dec!(0.0001),
            dec!(1),
        )
        .unwrap()
    }

    #[test]
    fn build_app_does_not_panic_and_returns_a_router() {
        let mock = MockMarketDataProvider::new();
        let gateway = Arc::new(Gateway::new(Box::new(mock), 16));
        let _router = build_app(gateway, None, vec![btc_usdt()]);
    }

    #[tokio::test]
    async fn market_endpoint_requires_the_bearer_token_when_configured() {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;

        let gateway = Arc::new(Gateway::new(Box::new(MockMarketDataProvider::new()), 16));
        let token = Arc::new(apexes_security::BearerToken::new("gw-secret"));
        let app = build_app_secured(gateway, None, vec![btc_usdt()], Some(token));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let url = format!("ws://127.0.0.1:{port}/market");

        // No token: handshake refused (HTTP 401).
        let err = tokio_tungstenite::connect_async(&url).await.unwrap_err();
        assert!(
            matches!(&err, tokio_tungstenite::tungstenite::Error::Http(r) if r.status() == 401),
            "{err:?}"
        );

        // Wrong token: refused.
        let mut bad = url.as_str().into_client_request().unwrap();
        bad.headers_mut()
            .insert("Authorization", "Bearer wrong".parse().unwrap());
        assert!(tokio_tungstenite::connect_async(bad).await.is_err());

        // Right token: connects.
        let mut good = url.as_str().into_client_request().unwrap();
        good.headers_mut()
            .insert("Authorization", "Bearer gw-secret".parse().unwrap());
        assert!(tokio_tungstenite::connect_async(good).await.is_ok());
    }

    #[tokio::test]
    async fn healthz_is_open_even_when_market_requires_a_token() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let gateway = Arc::new(Gateway::new(Box::new(MockMarketDataProvider::new()), 16));
        let token = Arc::new(apexes_security::BearerToken::new("gw-secret"));
        let app = build_app_secured(gateway, None, vec![btc_usdt()], Some(token));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        stream
            .write_all(b"GET /healthz HTTP/1.0\r\nHost: x\r\n\r\n")
            .await
            .unwrap();
        let mut raw = String::new();
        stream.read_to_string(&mut raw).await.unwrap();
        assert!(
            raw.starts_with("HTTP/1.0 200") || raw.starts_with("HTTP/1.1 200"),
            "{raw}"
        );
        assert!(raw.contains("ok"));
    }
    #[tokio::test]
    async fn quiet_gateway_replies_to_websocket_ping() {
        let gateway = Arc::new(Gateway::new(Box::new(MockMarketDataProvider::new()), 16));
        let app = build_app(gateway, None, vec![btc_usdt()]);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let (mut socket, _) =
            tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{port}/market"))
                .await
                .unwrap();
        socket
            .send(tokio_tungstenite::tungstenite::Message::Ping(
                vec![1, 2, 3].into(),
            ))
            .await
            .unwrap();
        let pong = tokio::time::timeout(std::time::Duration::from_secs(2), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            matches!(pong, tokio_tungstenite::tungstenite::Message::Pong(payload) if payload.as_ref() == [1,2,3])
        );
        task.abort();
    }
}
