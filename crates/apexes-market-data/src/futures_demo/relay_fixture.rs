//! Exercise the relay client's independent admission against a peer that
//! can deliberately violate the protocol. The real relay cannot emit these
//! invalid frames, so a separate numeric-loopback peer is necessary.
use super::*;
use apexes_core::{AssetClass, MarkPriceUpdate, MarketType, Side, TradeEvent};
use chrono::DateTime;
use rust_decimal_macros::dec;
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::{
        handshake::server::{Callback, ErrorResponse, Request, Response},
        http::HeaderValue,
    },
};

const TOKEN: &str = "offline-public-relay-fixture-token-012345";
const IO: Duration = Duration::from_secs(5);
type Peer = WebSocketStream<TcpStream>;

#[derive(Clone, Copy)]
enum Identity {
    Exact,
    Missing,
    WrongNetwork,
    WrongProduct,
    PartialScope,
    DuplicateScope,
}

impl Callback for Identity {
    #[allow(clippy::result_large_err)]
    fn on_request(
        self,
        request: &Request,
        mut response: Response,
    ) -> Result<Response, ErrorResponse> {
        assert_eq!(request.uri().path(), PATH);
        assert!(request.uri().query().is_none());
        assert_eq!(
            request
                .headers()
                .get("authorization")
                .unwrap()
                .to_str()
                .unwrap(),
            format!("Bearer {TOKEN}")
        );
        assert!(!request.headers().contains_key("x-mbx-apikey"));
        let scope =
            DemoRelayScope::from_instruments(&[instrument("BTCUSDT"), instrument("ETHUSDT")])
                .unwrap();
        assert!(scope.matches_headers(request.headers()));

        let headers = response.headers_mut();
        headers.insert(NETWORK_HEADER, HeaderValue::from_static(NETWORK));
        headers.insert(PRODUCT_HEADER, HeaderValue::from_static(PRODUCT));
        headers.insert(SCOPE_HEADER, HeaderValue::from_static("BTCUSDT,ETHUSDT"));
        match self {
            Self::Exact => (),
            Self::Missing => {
                headers.remove(PRODUCT_HEADER);
            }
            Self::WrongNetwork => {
                headers.insert(NETWORK_HEADER, HeaderValue::from_static("mainnet"));
            }
            Self::WrongProduct => {
                headers.insert(PRODUCT_HEADER, HeaderValue::from_static("binance-spot"));
            }
            Self::PartialScope => {
                headers.insert(SCOPE_HEADER, HeaderValue::from_static("BTCUSDT"));
            }
            Self::DuplicateScope => {
                headers.append(SCOPE_HEADER, HeaderValue::from_static("BTCUSDT,ETHUSDT"));
            }
        }
        Ok(response)
    }
}

fn instrument(symbol: &str) -> Instrument {
    Instrument::new(
        symbol,
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Perpetual,
        None,
        Some("USDT".into()),
        dec!(0.1),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap()
}

async fn handshake(
    identity: Identity,
) -> (Result<BoxStream<'static, MarketEvent>, ApexesError>, Peer) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (tcp, peer) = timeout(IO, listener.accept()).await.unwrap().unwrap();
        assert!(peer.ip().is_loopback());
        timeout(IO, accept_hdr_async(tcp, identity))
            .await
            .unwrap()
            .unwrap()
    });
    let provider = BinanceFuturesDemoRelayProvider::new(port, TOKEN.into()).unwrap();
    let output = timeout(
        IO,
        provider.subscribe(&[instrument("ETHUSDT"), instrument("BTCUSDT")]),
    )
    .await
    .unwrap();
    let socket = timeout(IO, server).await.unwrap().unwrap();
    (output, socket)
}

async fn connected() -> (BoxStream<'static, MarketEvent>, Peer) {
    let (output, socket) = handshake(Identity::Exact).await;
    (output.unwrap(), socket)
}

fn trade(symbol: &str, id: u64, ms: i64) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: symbol.into(),
        venue: Venue::Binance,
        timestamp: DateTime::from_timestamp_millis(ms).unwrap(),
        price: dec!(10),
        quantity: dec!(1),
        side: Some(Side::Buy),
        trade_id: Some(format!("agg:{id}")),
    })
}

async fn send(peer: &mut Peer, msg: Message) {
    timeout(IO, peer.send(msg)).await.unwrap().unwrap();
}

async fn emit(peer: &mut Peer, event: &MarketEvent) {
    send(
        peer,
        Message::Text(serde_json::to_string(event).unwrap().into()),
    )
    .await;
}

async fn ended(output: &mut BoxStream<'static, MarketEvent>) {
    assert!(timeout(IO, output.next()).await.unwrap().is_none());
    assert!(timeout(IO, output.next()).await.unwrap().is_none());
}

#[tokio::test]
async fn handshake_refuses_missing_foreign_partial_and_duplicate_identity() {
    for identity in [
        Identity::Missing,
        Identity::WrongNetwork,
        Identity::WrongProduct,
        Identity::PartialScope,
        Identity::DuplicateScope,
    ] {
        let (output, _peer) = handshake(identity).await;
        assert!(output.is_err());
    }
}

#[tokio::test]
async fn same_aggregate_id_for_different_symbols_is_not_duplicate() {
    let (mut output, mut peer) = connected().await;
    for symbol in ["ETHUSDT", "BTCUSDT"] {
        emit(&mut peer, &trade(symbol, 1, Utc::now().timestamp_millis())).await;
        let event = timeout(IO, output.next()).await.unwrap().unwrap();
        assert_eq!(event.symbol(), symbol);
    }
    emit(
        &mut peer,
        &trade("ETHUSDT", 1, Utc::now().timestamp_millis()),
    )
    .await;
    ended(&mut output).await;
}

#[tokio::test]
async fn valid_handshake_does_not_authorize_foreign_or_stale_frames() {
    for (symbol, offset) in [("SOLUSDT", 0), ("BTCUSDT", -31_000), ("ETHUSDT", 7_000)] {
        let (mut output, mut peer) = connected().await;
        emit(
            &mut peer,
            &trade(symbol, 1, Utc::now().timestamp_millis() + offset),
        )
        .await;
        ended(&mut output).await;
    }
}

#[tokio::test]
async fn malformed_oversized_and_binary_payloads_are_permanent_eof() {
    for msg in [
        Message::Text("{".into()),
        Message::Text("x".repeat(MAX_FRAME + 1).into()),
        Message::Binary(vec![1].into()),
    ] {
        let (mut output, mut peer) = connected().await;
        send(&mut peer, msg).await;
        ended(&mut output).await;
    }
}

#[tokio::test]
async fn ping_pong_does_not_replace_real_event_and_disconnect_is_terminal() {
    let (mut output, mut peer) = connected().await;
    let ms = Utc::now().timestamp_millis();
    let event = MarketEvent::MarkPrice(MarkPriceUpdate {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        timestamp: DateTime::from_timestamp_millis(ms).unwrap(),
        mark_price: dec!(10),
        funding: None,
    });
    let peer_task = tokio::spawn(async move {
        send(&mut peer, Message::Ping(vec![3, 7].into())).await;
        let reply = timeout(IO, peer.next()).await.unwrap().unwrap().unwrap();
        assert_eq!(reply, Message::Pong(vec![3, 7].into()));
        emit(&mut peer, &event).await;
        send(&mut peer, Message::Close(None)).await;
    });
    let event = timeout(IO, output.next()).await.unwrap().unwrap();
    assert!(matches!(event, MarketEvent::MarkPrice(mark) if mark.mark_price == dec!(10)));
    ended(&mut output).await;
    timeout(IO, peer_task).await.unwrap().unwrap();
}
