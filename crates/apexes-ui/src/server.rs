//! `axum`-based WebSocket server: subscribes to a caller-supplied
//! `MarketEventBus` for a caller-supplied instrument list, and for
//! every connecting WebSocket client, forwards each `Trade`/`Tick`
//! `MarketEvent` as a JSON text frame. `/ws/depth` additionally forwards
//! depth observations after ordered per-instrument invalidations. Both
//! endpoints close on broadcast lag rather than silently skipping events.
//! Parameterized over an already-constructed `Arc<MarketEventBus>`
//! (not a function that builds its own `BinanceMarketDataProvider`
//! internally) specifically so tests can inject
//! `apexes_message_bus::test_support::MockMarketDataProvider` instead
//! of a real Binance connection -- see this crate's own tests below
//! and Task 4's `tests/server_client_roundtrip.rs`.

use apexes_core::{DepthUpdate, Instrument, MarketEvent};
use apexes_message_bus::MarketEventBus;
use axum::Router;
use axum::extract::State;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::any;
use futures::{SinkExt, StreamExt};
use std::sync::Arc;

#[derive(Clone)]
struct AppState {
    bus: Arc<MarketEventBus>,
    instruments: Arc<Vec<Instrument>>,
}

/// Builds the `axum::Router` this crate's server task serves. Callers
/// (production: `main.rs`; tests: this file and
/// `tests/server_client_roundtrip.rs`) are responsible for binding a
/// listener and calling `axum::serve` themselves -- this function's
/// only job is producing the router, so it stays testable without a
/// real network bind.
pub fn build_app(bus: Arc<MarketEventBus>, instruments: Vec<Instrument>) -> Router {
    let state = AppState {
        bus,
        instruments: Arc::new(instruments),
    };
    Router::new()
        .route("/ws", any(ws_handler))
        .route("/ws/depth", any(depth_handler))
        .with_state(state)
}

async fn ws_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
    subscribe(ws, state, false).await
}

async fn depth_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
    subscribe(ws, state, true).await
}

async fn subscribe(ws: WebSocketUpgrade, state: AppState, depth: bool) -> axum::response::Response {
    // Establish upstream subscription before accepting the upgrade. A
    // terminated bus must not look like a newly connected market feed.
    let receiver = match state.bus.subscribe(&state.instruments).await {
        Ok(receiver) => receiver,
        Err(error) => {
            tracing::warn!(
                ?error,
                "apexes-ui server: bus.subscribe failed, closing socket"
            );
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
    };
    ws.on_upgrade(move |socket| handle_socket(socket, receiver, depth, state.instruments))
        .into_response()
}

async fn handle_socket(
    socket: WebSocket,
    mut receiver: tokio::sync::broadcast::Receiver<MarketEvent>,
    depth: bool,
    instruments: Arc<Vec<Instrument>>,
) {
    let (mut sender, mut incoming) = socket.split();
    if depth {
        // Ordered reset before any data on this socket, even when the UI
        // misses intermediate watch status changes during rapid reconnect.
        for i in instruments.iter() {
            let reset = MarketEvent::Depth(DepthUpdate {
                source: None,
                asset_class: None,
                symbol: i.symbol.clone(),
                venue: i.venue,
                bids: Vec::new(),
                asks: Vec::new(),
                sequence: None,
                source_range: None,
                is_snapshot: true,
                timestamp: chrono::Utc::now(),
            });
            let Ok(json) = serde_json::to_string(&reset) else {
                return;
            };
            if sender.send(Message::Text(json.into())).await.is_err() {
                return;
            }
        }
    }

    loop {
        let event = tokio::select! {
            message = incoming.next() => {
                match message {
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return,
                    _ => continue,
                }
            }
            event = receiver.recv() => {
                match event {
                    Ok(event) => event,
                    Err(_) => {
                        let _ = sender.send(Message::Close(None)).await;
                        return;
                    }
                }
            }
        };
        if !(matches!(event, MarketEvent::Trade(_) | MarketEvent::Tick(_))
            || depth && matches!(event, MarketEvent::Depth(_)))
        {
            continue;
        }
        let json = match serde_json::to_string(&event) {
            Ok(json) => json,
            Err(error) => {
                tracing::warn!(?error, "apexes-ui server: failed to serialize MarketEvent");
                continue;
            }
        };
        if sender.send(Message::Text(json.into())).await.is_err() {
            tracing::info!("apexes-ui server: client disconnected, stopping forward loop");
            return;
        }
    }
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
        let bus = Arc::new(MarketEventBus::new(Box::new(mock)));
        let _router = build_app(bus, vec![btc_usdt()]);
    }
}
