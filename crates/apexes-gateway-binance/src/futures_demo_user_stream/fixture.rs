//! In-crate loopback transport. No release-build endpoint override.
use super::*;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::handshake::server::{ErrorResponse, Request as WsRequest, Response as WsResponse},
};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate, matchers::path};

const LISTEN: &str = "OfflineListenKeyFixture12345678";
const OTHER: &str = "ChangedListenKeyFixture12345678";
const API: &str = "OfflineDemoApiKeyFixture1234";
const CLIENT: &str = "69f70895-4a0e-4506-9c2e-f26b536a1af1";
const IO: Duration = Duration::from_secs(3);

#[derive(Clone, Copy)]
enum KeyReply {
    Same,
    Changed,
    Http,
    Invalid,
}
struct KeyState {
    requests: Vec<String>,
    create: KeyReply,
    renew: KeyReply,
}
impl Default for KeyState {
    fn default() -> Self {
        Self {
            requests: Vec::new(),
            create: KeyReply::Same,
            renew: KeyReply::Same,
        }
    }
}
#[derive(Clone)]
struct KeyHandler {
    api: String,
    state: Arc<Mutex<KeyState>>,
}
impl Respond for KeyHandler {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let mut state = self.state.lock().unwrap();
        let method = request.method.as_str();
        state.requests.push(method.to_owned());
        if request
            .headers
            .get("x-mbx-apikey")
            .and_then(|v| v.to_str().ok())
            != Some(self.api.as_str())
            || request.url.query().is_some()
            || !request.body.is_empty()
        {
            return ResponseTemplate::new(400);
        }
        match match method {
            "POST" => state.create,
            "PUT" => state.renew,
            _ => return ResponseTemplate::new(405),
        } {
            KeyReply::Same => ResponseTemplate::new(200).set_body_json(json!({"listenKey":LISTEN})),
            KeyReply::Changed => {
                ResponseTemplate::new(200).set_body_json(json!({"listenKey":OTHER}))
            }
            KeyReply::Http => ResponseTemplate::new(503),
            KeyReply::Invalid => {
                ResponseTemplate::new(200).set_body_json(json!({"listenKey":"bad/key"}))
            }
        }
    }
}
struct KeyVenue {
    server: MockServer,
    state: Arc<Mutex<KeyState>>,
}
impl KeyVenue {
    async fn new(api: &str) -> Self {
        let server = MockServer::start().await;
        assert!(server.address().ip().is_loopback());
        let state = Arc::new(Mutex::new(KeyState::default()));
        Mock::given(path("/fapi/v1/listenKey"))
            .respond_with(KeyHandler {
                api: api.into(),
                state: state.clone(),
            })
            .mount(&server)
            .await;
        Self { server, state }
    }
    fn client(&self, api: &str) -> KeyClient {
        let mut client = KeyClient::new(api).unwrap();
        client.http = reqwest::Client::builder()
            .no_proxy()
            .retry(reqwest::retry::never())
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(REQUEST_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .build()
            .unwrap();
        client.fixture_rest = Some(format!("{}/fapi/v1/listenKey", self.server.uri()));
        client
    }
    fn requests(&self) -> Vec<String> {
        self.state.lock().unwrap().requests.clone()
    }
    fn renew(&self, reply: KeyReply) {
        self.state.lock().unwrap().renew = reply;
    }
}

// Tungstenite's callback contract fixes ErrorResponse to an unboxed HTTP response.
// This test-only callback always returns Ok after checking the handshake.
#[allow(clippy::result_large_err)]
fn verify_private_handshake(
    request: &WsRequest,
    response: WsResponse,
) -> Result<WsResponse, ErrorResponse> {
    assert_eq!(request.uri().path(), format!("/private/ws/{LISTEN}"));
    assert!(request.uri().query().is_none());
    assert!(!request.headers().contains_key("x-mbx-apikey"));
    Ok(response)
}

/// Real server-side websocket peer and isolated listen-key REST fixture.
/// Available only to other in-crate test modules. No production session
/// can be constructed from this interface.
pub(crate) struct PrivatePeer {
    keys: KeyVenue,
    socket: WebSocketStream<TcpStream>,
}
impl PrivatePeer {
    pub(crate) async fn connect(
        api: &str,
        symbol: &str,
        margin: MarginMode,
    ) -> (BinanceFuturesDemoUserStream, Self) {
        let keys = KeyVenue::new(api).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        assert!(address.ip().is_loopback());
        let accept = tokio::spawn(async move {
            let (tcp, peer) = listener.accept().await.unwrap();
            assert!(peer.ip().is_loopback());
            accept_hdr_async(tcp, verify_private_handshake)
                .await
                .unwrap()
        });
        let stream = BinanceFuturesDemoUserStream::connect_inner(
            DemoUserScope::new(api, symbol, margin).unwrap(),
            keys.client(api),
            &format!("ws://{address}/private/ws"),
        )
        .await
        .unwrap();
        let socket = timeout(IO, accept).await.unwrap().unwrap();
        assert_eq!(keys.requests(), ["POST"]);
        (stream, Self { keys, socket })
    }
    pub(crate) async fn send(&mut self, value: Value) {
        self.send_message(Message::Text(value.to_string().into()))
            .await;
    }
    async fn send_message(&mut self, message: Message) {
        timeout(IO, self.socket.send(message))
            .await
            .unwrap()
            .unwrap();
    }
    pub(crate) async fn close(&mut self) {
        timeout(IO, self.socket.close(None)).await.unwrap().unwrap();
    }
    pub(crate) fn key_requests(&self) -> Vec<String> {
        self.keys.requests()
    }
}

fn hint(at: i64, id: i64) -> Value {
    json!({"e":"TRADE_LITE","E":at,"T":at,"s":"BTCUSDT","c":CLIENT,"i":42,"t":id})
}
fn now() -> i64 {
    Utc::now().timestamp_millis()
}
fn expire_renewal(stream: &mut BinanceFuturesDemoUserStream) {
    stream.deadlines.keepalive = Instant::now();
}
async fn pair() -> (BinanceFuturesDemoUserStream, PrivatePeer) {
    PrivatePeer::connect(API, "BTCUSDT", MarginMode::Isolated).await
}

#[tokio::test]
async fn listen_key_creation_is_authenticated_bounded_and_not_retried() {
    for (reply, error) in [
        (KeyReply::Http, DemoUserStreamError::Http(503)),
        (KeyReply::Invalid, DemoUserStreamError::ListenKey),
    ] {
        let keys = KeyVenue::new(API).await;
        keys.state.lock().unwrap().create = reply;
        assert_eq!(keys.client(API).key(Method::POST).await, Err(error));
        assert_eq!(keys.requests(), ["POST"]);
    }
    let keys = KeyVenue::new(API).await;
    assert_eq!(
        keys.client("WrongApiKeyFixture123456")
            .key(Method::POST)
            .await,
        Err(DemoUserStreamError::Http(400))
    );
    assert_eq!(keys.requests(), ["POST"]);
}

#[tokio::test]
async fn same_key_renewal_preserves_watermark_and_connection_deadline() {
    let (mut stream, mut peer) = pair().await;
    let at = now();
    peer.send(hint(at, 1)).await;
    assert!(matches!(
        stream.next_observation().await.unwrap().event,
        DemoPrivateEvent::TradeHint { trade_id: 1, .. }
    ));
    let connection = stream.deadlines.connection;
    let heartbeat = stream.deadlines.heartbeat;
    expire_renewal(&mut stream);
    peer.send(hint(at + 1, 2)).await;
    assert!(matches!(
        stream.next_observation().await.unwrap().event,
        DemoPrivateEvent::TradeHint { trade_id: 2, .. }
    ));
    assert_eq!(peer.key_requests(), ["POST", "PUT"]);
    assert_eq!(stream.deadlines.connection, connection);
    assert!(stream.deadlines.heartbeat >= heartbeat);
    // A renewal is not permission to reset ordering or replay old events.
    expire_renewal(&mut stream);
    peer.send(hint(at + 1, 2)).await;
    assert_eq!(
        stream.next_observation().await,
        Err(DemoUserStreamError::Ordering)
    );
    assert_eq!(peer.key_requests(), ["POST", "PUT", "PUT"]);
    assert!(stream.socket.is_none());
}

#[tokio::test]
async fn renewal_refusal_changed_key_or_invalid_body_ends_without_reconnect() {
    for (reply, error) in [
        (KeyReply::Changed, DemoUserStreamError::KeyChanged),
        (KeyReply::Http, DemoUserStreamError::Http(503)),
        (KeyReply::Invalid, DemoUserStreamError::ListenKey),
    ] {
        let (mut stream, peer) = pair().await;
        peer.keys.renew(reply);
        expire_renewal(&mut stream);
        assert_eq!(stream.next_observation().await, Err(error));
        assert_eq!(
            stream.next_observation().await,
            Err(DemoUserStreamError::Ended)
        );
        assert!(stream.socket.is_none());
        assert_eq!(peer.key_requests(), ["POST", "PUT"]);
    }
}

#[tokio::test]
async fn hard_lease_or_heartbeat_expiry_precedes_renewal_and_buffered_data() {
    for heartbeat in [false, true] {
        let (mut stream, mut peer) = pair().await;
        peer.send(hint(now(), 1)).await;
        expire_renewal(&mut stream);
        if heartbeat {
            stream.deadlines.heartbeat = Instant::now();
        } else {
            stream.deadlines.lease = Instant::now();
        }
        assert_eq!(
            stream.next_observation().await,
            Err(DemoUserStreamError::Deadline)
        );
        assert_eq!(peer.key_requests(), ["POST"]);
    }
}

#[tokio::test]
async fn configured_websocket_size_and_foreign_frames_end_boundary() {
    let (mut stream, mut peer) = pair().await;
    peer.send_message(Message::Text("x".repeat(MAX_FRAME + 1).into()))
        .await;
    assert_eq!(
        stream.next_observation().await,
        Err(DemoUserStreamError::Disconnected)
    );
    assert_eq!(
        stream.next_observation().await,
        Err(DemoUserStreamError::Ended)
    );
    let (mut stream, mut peer) = pair().await;
    let mut raw = hint(now(), 1);
    raw["s"] = json!("ETHUSDT");
    peer.send(raw).await;
    assert_eq!(
        stream.next_observation().await,
        Err(DemoUserStreamError::Foreign)
    );
    assert_eq!(peer.key_requests(), ["POST"]);
}

#[tokio::test]
async fn ping_does_not_deliver_an_account_event_and_disconnect_never_deletes_key() {
    let (mut stream, mut peer) = pair().await;
    peer.send_message(Message::Ping(vec![1, 2, 3].into())).await;
    let exchange = async {
        let pong = timeout(IO, peer.socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(pong, Message::Pong(vec![1, 2, 3].into()));
        peer.send(hint(now(), 1)).await;
    };
    let (event, ()) = tokio::join!(stream.next_observation(), exchange);
    assert!(matches!(
        event.unwrap().event,
        DemoPrivateEvent::TradeHint { trade_id: 1, .. }
    ));
    peer.close().await;
    assert_eq!(
        stream.next_observation().await,
        Err(DemoUserStreamError::Disconnected)
    );
    drop(stream);
    assert_eq!(peer.key_requests(), ["POST"]);
}
