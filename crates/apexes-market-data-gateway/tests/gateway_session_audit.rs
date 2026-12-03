//! 11.2: real loopback WebSocket lifecycle and access-audit compatibility.
use apexes_market_data_gateway::{Gateway, build_app_with_access_audit};
use apexes_message_bus::test_support::MockMarketDataProvider;
use apexes_security::{AuditLog, BearerToken};
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

const TOKEN: &str = "private-session-test-bearer";
const MARKER: &str = "private-session-query-marker";
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

struct Server {
    address: String,
    dir: tempfile::TempDir,
    task: JoinHandle<()>,
}

impl Server {
    async fn start(secured: bool, audited: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let audit =
            audited.then(|| Arc::new(AuditLog::open(&dir.path().join("audit.jsonl")).unwrap()));
        let app = build_app_with_access_audit(
            Arc::new(Gateway::new(Box::new(MockMarketDataProvider::new()), 8)),
            None,
            vec![],
            secured.then(|| Arc::new(BearerToken::new(TOKEN))),
            Some("testnet".into()),
            None,
            audit,
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self { address, dir, task }
    }

    fn audit_path(&self) -> std::path::PathBuf {
        self.dir.path().join("audit.jsonl")
    }

    async fn connect(&self, query: &str, token: Option<&str>) -> Socket {
        let mut request = format!("ws://{}/market{query}", self.address)
            .into_client_request()
            .unwrap();
        if let Some(token) = token {
            request
                .headers_mut()
                .insert("authorization", format!("Bearer {token}").parse().unwrap());
        }
        let (socket, response) = connect_async(request).await.unwrap();
        assert_eq!(response.status().as_u16(), 101);
        assert_eq!(response.headers()["x-apexes-network"], "testnet");
        socket
    }

    async fn records(&self, count: usize) -> Vec<Value> {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let records = read_records(&self.audit_path());
                if records.len() >= count {
                    assert_eq!(records.len(), count);
                    return records;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("audit records did not arrive")
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn read_records(path: &Path) -> Vec<Value> {
    let raw = std::fs::read_to_string(path).unwrap();
    assert!(!raw.contains(TOKEN));
    assert!(!raw.contains(MARKER));
    // A concurrent append may expose an unfinished trailing line.
    raw.split_inclusive('\n')
        .filter(|line| line.ends_with('\n'))
        .map(|line| {
            let mut value: Value = serde_json::from_str(line).unwrap();
            let ts = value.as_object_mut().unwrap().remove("ts").unwrap();
            chrono::DateTime::parse_from_rfc3339(ts.as_str().unwrap()).unwrap();
            value
        })
        .collect()
}

fn access(actor: &str, authorized: bool, status: u16) -> Value {
    json!({"actor": actor, "action": "gateway_access",
           "detail": {"route": "market", "authorized": authorized, "status": status}})
}

fn assert_pair(records: &[Value], actor: &str, replay: bool, reason: &str) -> String {
    let open = records
        .iter()
        .find(|v| v["action"] == "gateway_session_open")
        .unwrap();
    let id = open["detail"]["session_id"].as_str().unwrap();
    assert_eq!(uuid::Uuid::parse_str(id).unwrap().get_version_num(), 4);
    assert_eq!(
        open,
        &json!({"actor": actor, "action": "gateway_session_open",
        "detail": {"route": "market", "session_id": id, "replay_requested": replay}})
    );
    let close = records
        .iter()
        .find(|v| v["action"] == "gateway_session_close")
        .unwrap();
    assert_eq!(
        close,
        &json!({"actor": actor, "action": "gateway_session_close",
        "detail": {"route": "market", "session_id": id, "replay_requested": replay, "reason": reason}})
    );
    let open_index = records.iter().position(|v| v == open).unwrap();
    let close_index = records.iter().position(|v| v == close).unwrap();
    assert!(open_index < close_index);
    id.to_owned()
}

#[tokio::test]
async fn authenticated_peer_close_has_exact_lifecycle_schema() {
    let server = Server::start(true, true).await;
    let mut ws = server
        .connect(&format!("?marker={MARKER}"), Some(TOKEN))
        .await;
    let records = server.records(2).await;
    assert_eq!(records[0], access("market-shared", true, 101));
    assert_eq!(records[1]["action"], "gateway_session_open");
    ws.send(Message::Close(None)).await.unwrap();
    let records = server.records(3).await;
    assert_pair(&records, "market-shared", false, "peer_close");
}

#[tokio::test]
async fn anonymous_replay_unavailable_records_only_boolean_and_reason() {
    let server = Server::start(false, true).await;
    let mut ws = server
        .connect(
            &format!("?replay_from=2026-01-01T00%3A00%3A00Z&marker={MARKER}"),
            None,
        )
        .await;
    let frame = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(frame, Message::Close(_)));
    let records = server.records(3).await;
    assert_eq!(records[0], access("anonymous", true, 101));
    assert_pair(&records, "anonymous", true, "replay_unavailable");
    assert!(!records.iter().any(|v| v.to_string().contains("2026-01-01")));
}

#[tokio::test]
async fn two_connections_have_distinct_ids_and_independent_closures() {
    let server = Server::start(true, true).await;
    let mut first = server.connect("", Some(TOKEN)).await;
    let mut second = server.connect("", Some(TOKEN)).await;
    let records = server.records(4).await;
    let ids: Vec<_> = records
        .iter()
        .filter(|v| v["action"] == "gateway_session_open")
        .map(|v| v["detail"]["session_id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(ids.len(), 2);
    assert_ne!(ids[0], ids[1]);
    second.send(Message::Close(None)).await.unwrap();
    server.records(5).await;
    first.send(Message::Close(None)).await.unwrap();
    let records = server.records(6).await;
    for id in ids {
        let pair: Vec<_> = records
            .iter()
            .filter(|v| v["detail"]["session_id"] == id)
            .cloned()
            .collect();
        assert_eq!(pair.len(), 2);
        assert_eq!(assert_pair(&pair, "market-shared", false, "peer_close"), id);
    }
}

#[tokio::test]
async fn denied_and_malformed_requests_do_not_create_sessions() {
    let server = Server::start(true, true).await;
    let client = reqwest::Client::new();
    let url = format!("http://{}/market?marker={MARKER}", server.address);
    let denied = client.get(&url).send().await.unwrap();
    assert_eq!(denied.status().as_u16(), 401);
    let malformed = client.get(&url).bearer_auth(TOKEN).send().await.unwrap();
    assert_eq!(malformed.status().as_u16(), 400);
    let records = server.records(2).await;
    assert_eq!(
        records,
        vec![
            access("denied", false, 401),
            access("market-shared", true, 400)
        ]
    );
}

#[tokio::test]
async fn absent_audit_configuration_preserves_websocket_access() {
    let server = Server::start(true, false).await;
    let mut ws = server.connect("", Some(TOKEN)).await;
    ws.send(Message::Close(None)).await.unwrap();
    assert!(!server.audit_path().exists());
}

#[tokio::test]
async fn abrupt_disconnect_is_not_reported_as_clean_peer_close() {
    let server = Server::start(false, true).await;
    let ws = server.connect("", None).await;
    server.records(2).await;
    drop(ws);
    let records = server.records(3).await;
    let close = records
        .iter()
        .find(|v| v["action"] == "gateway_session_close")
        .unwrap();
    let reason = close["detail"]["reason"].as_str().unwrap();
    assert!(matches!(reason, "peer_eof" | "receive_failed"));
    assert_pair(&records, "anonymous", false, reason);
}

#[tokio::test]
async fn ping_pong_does_not_end_or_duplicate_a_session() {
    let server = Server::start(true, true).await;
    let mut ws = server.connect("", Some(TOKEN)).await;
    server.records(2).await;
    for payload in [b"first".as_slice(), b"second".as_slice()] {
        ws.send(Message::Ping(payload.to_vec().into()))
            .await
            .unwrap();
        let frame = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(frame, Message::Pong(payload.to_vec().into()));
        assert_eq!(read_records(&server.audit_path()).len(), 2);
    }
    ws.send(Message::Close(None)).await.unwrap();
    assert_pair(
        &server.records(3).await,
        "market-shared",
        false,
        "peer_close",
    );
}

#[cfg(unix)]
#[tokio::test]
async fn runtime_audit_path_replacement_does_not_change_access_policy() {
    let server = Server::start(true, true).await;
    let mut first = server.connect("", Some(TOKEN)).await;
    server.records(2).await;
    let original = server.dir.path().join("original.jsonl");
    std::fs::rename(server.audit_path(), &original).unwrap();
    std::fs::write(server.audit_path(), "replacement").unwrap();
    first.send(Message::Close(None)).await.unwrap();
    let mut second = server.connect("", Some(TOKEN)).await;
    second
        .send(Message::Ping(b"still-authorized".to_vec().into()))
        .await
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(5), second.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(frame, Message::Pong(b"still-authorized".to_vec().into()));
    second.send(Message::Close(None)).await.unwrap();
    assert_eq!(
        std::fs::read_to_string(server.audit_path()).unwrap(),
        "replacement"
    );
    assert_eq!(read_records(&original).len(), 2);
}
