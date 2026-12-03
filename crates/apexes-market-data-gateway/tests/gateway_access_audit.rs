use apexes_market_data_gateway::{Gateway, build_app_with_access_audit};
use apexes_message_bus::test_support::MockMarketDataProvider;
use apexes_security::{AuditLog, BearerToken};
use futures::SinkExt;
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use std::{path::PathBuf, sync::Arc};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

const MARKET: &str = "private-market-test-token";
const METRICS: &str = "private-metrics-test-token";
const BAD: &str = "private-rejected-test-token";
const QUERY: &str = "private-query-marker";

struct AuditFile {
    directory: PathBuf,
    path: PathBuf,
}

impl AuditFile {
    fn new(label: &str) -> Self {
        let directory = std::env::temp_dir().join(format!(
            "apexes-gateway-audit-{label}-{}",
            std::process::id()
        ));
        std::fs::create_dir(&directory).unwrap();
        let path = directory.join("audit.jsonl");
        Self { directory, path }
    }

    fn read(&self) -> Vec<Value> {
        let raw = std::fs::read_to_string(&self.path).unwrap();
        for secret in [MARKET, METRICS, BAD, QUERY] {
            assert!(!raw.contains(secret));
        }
        raw.split_inclusive('\n')
            .filter(|line| line.ends_with('\n'))
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
}

impl Drop for AuditFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

async fn serve(file: &AuditFile, secured: bool) -> (String, tokio::task::JoinHandle<()>) {
    let gateway = Arc::new(Gateway::new(Box::new(MockMarketDataProvider::new()), 8));
    let app = build_app_with_access_audit(
        gateway,
        None,
        vec![],
        secured.then(|| Arc::new(BearerToken::new(MARKET))),
        Some("testnet".into()),
        secured.then(|| Arc::new(BearerToken::new(METRICS))),
        Some(Arc::new(AuditLog::open(&file.path).unwrap())),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (addr.to_string(), task)
}

fn record(actor: &str, route: &str, authorized: bool, status: u16) -> Value {
    json!({"actor":actor,"action":"gateway_access","detail":{"route":route,"authorized":authorized,"status":status}})
}

fn strip_timestamps(records: Vec<Value>) -> Vec<Value> {
    records
        .into_iter()
        .map(|mut item| {
            let timestamp = item.as_object_mut().unwrap().remove("ts").unwrap();
            chrono::DateTime::parse_from_rfc3339(timestamp.as_str().unwrap()).unwrap();
            item
        })
        .collect()
}

#[tokio::test]
async fn protected_routes_record_decisions_without_secrets_and_health_is_excluded() {
    let file = AuditFile::new("protected");
    let (addr, task) = serve(&file, true).await;
    let client = Client::new();
    let metrics = format!("http://{addr}/metrics?marker={QUERY}");
    let market = format!("http://{addr}/market?marker={QUERY}");
    for (url, token) in [(&metrics, MARKET), (&market, BAD), (&market, METRICS)] {
        let response = client.get(url).bearer_auth(token).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(response.headers()["www-authenticate"], "Bearer");
    }
    assert_eq!(
        client
            .get(&metrics)
            .bearer_auth(METRICS)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .get(format!("http://{addr}/healthz"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let mut request = format!("ws://{addr}/market?marker={QUERY}")
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("authorization", format!("Bearer {MARKET}").parse().unwrap());
    let (mut ws, response) = tokio_tungstenite::connect_async(request).await.unwrap();
    assert_eq!(response.status().as_u16(), 101);
    assert_eq!(response.headers()["x-apexes-network"], "testnet");
    let _ = SinkExt::close(&mut ws).await;
    assert_eq!(
        strip_timestamps(
            file.read()
                .into_iter()
                .filter(|v| v["action"] == "gateway_access")
                .collect()
        ),
        vec![
            record("denied", "metrics", false, 401),
            record("denied", "market", false, 401),
            record("denied", "market", false, 401),
            record("metrics-shared", "metrics", true, 200),
            record("market-shared", "market", true, 101),
        ]
    );
    task.abort();
}

#[tokio::test]
async fn public_market_is_labeled_anonymous_and_metrics_stays_absent() {
    let file = AuditFile::new("public");
    let (addr, task) = serve(&file, false).await;
    let client = Client::new();
    assert_eq!(
        client
            .get(format!("http://{addr}/metrics"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        client
            .get(format!("http://{addr}/healthz"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let (mut ws, response) =
        tokio_tungstenite::connect_async(format!("ws://{addr}/market?marker={QUERY}"))
            .await
            .unwrap();
    assert_eq!(response.status().as_u16(), 101);
    let _ = SinkExt::close(&mut ws).await;
    assert_eq!(
        strip_timestamps(
            file.read()
                .into_iter()
                .filter(|v| v["action"] == "gateway_access")
                .collect()
        ),
        vec![record("anonymous", "market", true, 101)]
    );
    task.abort();
}
