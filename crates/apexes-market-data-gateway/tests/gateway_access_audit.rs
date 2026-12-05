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

#[cfg(unix)]
#[tokio::test]
async fn offline_policy_reviewer_checks_real_public_and_protected_route_observations() {
    for secured in [false, true] {
        let file = AuditFile::new(if secured {
            "policy-protected"
        } else {
            "policy-public"
        });
        let policy_path = file.directory.join("policy.json");
        std::fs::write(
            &policy_path,
            serde_json::to_vec(&json!({
                "schema_version": 1,
                "routes": {
                    "market": if secured { "bearer" } else { "public" },
                    "metrics": if secured { "bearer" } else { "absent" },
                    "dex-history": "absent",
                    "dex-live": "absent",
                },
            }))
            .unwrap(),
        )
        .unwrap();
        let (addr, task) = serve(&file, secured).await;
        let client = Client::new();
        let market = format!("http://{addr}/market?marker={QUERY}");
        let metrics = format!("http://{addr}/metrics");
        let request = client.get(&market);
        let request = if secured {
            request.bearer_auth(MARKET)
        } else {
            request
        };
        // A plain HTTP request fails the WebSocket upgrade after successful
        // authorization. This must not be classified as a policy discrepancy.
        let response = request.send().await.unwrap();
        assert!(response.status().is_client_error());
        assert_ne!(response.status(), StatusCode::UNAUTHORIZED);
        if secured {
            assert_eq!(
                client.get(&market).send().await.unwrap().status(),
                StatusCode::UNAUTHORIZED
            );
            assert_eq!(
                client.get(&metrics).send().await.unwrap().status(),
                StatusCode::UNAUTHORIZED
            );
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
        } else {
            assert_eq!(
                client.get(&metrics).send().await.unwrap().status(),
                StatusCode::NOT_FOUND
            );
        }
        task.abort();
        let _ = task.await;
        assert_eq!(file.read().len(), if secured { 4 } else { 1 });
        let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../scripts/review_gateway_audit_policy.py");
        // The fixture computes the selected digests separately before
        // invoking the same offline CLI that operators use.
        let result = std::process::Command::new("python3")
            .args([
                "-B",
                "-c",
                r#"import hashlib, os, pathlib, sys
script, audit, policy = sys.argv[1:]
def sha(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()
os.execv(sys.executable, [sys.executable, "-B", script, audit, "--sha256", sha(audit),
                         "--policy", policy, "--policy-sha256", sha(policy)])
"#,
            ])
            .arg(script)
            .arg(&file.path)
            .arg(&policy_path)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let report: Value = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(report["policy_discrepancies"]["total_records"], 0);
        assert_eq!(report["runtime_access_policy_verified"], false);
        assert_eq!(report["record_count"], if secured { 4 } else { 1 });
        let observations = &report["expected_route_observations"];
        if secured {
            assert_eq!(observations["market"]["by_actor"]["market-shared"], 1);
            assert_eq!(observations["market"]["by_actor"]["denied"], 1);
            assert_eq!(observations["metrics"]["by_actor"]["metrics-shared"], 1);
            assert_eq!(observations["metrics"]["by_actor"]["denied"], 1);
        } else {
            assert_eq!(observations["market"]["by_actor"]["anonymous"], 1);
            assert_eq!(observations["metrics"]["access_records"], 0);
        }
        let summary = String::from_utf8(result.stdout).unwrap();
        for secret in [MARKET, METRICS, BAD, QUERY] {
            assert!(!summary.contains(secret));
        }
    }
}

#[tokio::test]
async fn ambiguous_credentials_are_denied_on_market_and_metrics_routes() {
    use tokio_tungstenite::tungstenite::Error;
    let file = AuditFile::new("ambiguous");
    let (addr, task) = serve(&file, true).await;
    let client = Client::new();
    for (first, second) in [(METRICS, MARKET), (MARKET, METRICS), (METRICS, METRICS)] {
        let response = client
            .get(format!("http://{addr}/metrics"))
            .header("authorization", format!("Bearer {first}"))
            .header("authorization", format!("Bearer {second}"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(response.headers()["www-authenticate"], "Bearer");
    }
    let url = format!("ws://{addr}/market");
    for (first, second) in [(MARKET, METRICS), (METRICS, MARKET), (MARKET, MARKET)] {
        let mut request = url.as_str().into_client_request().unwrap();
        request
            .headers_mut()
            .append("authorization", format!("Bearer {first}").parse().unwrap());
        request
            .headers_mut()
            .append("authorization", format!("Bearer {second}").parse().unwrap());
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            tokio_tungstenite::connect_async(request),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(matches!(error, Error::Http(response) if response.status() == 401));
    }
    let mut request = url.as_str().into_client_request().unwrap();
    request.headers_mut().insert(
        "authorization",
        format!("Bearer {MARKET},Bearer {METRICS}").parse().unwrap(),
    );
    let error = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        tokio_tungstenite::connect_async(request),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(matches!(error, Error::Http(response) if response.status() == 401));
    let records = strip_timestamps(file.read());
    assert_eq!(
        records,
        [
            vec![record("denied", "metrics", false, 401); 3],
            vec![record("denied", "market", false, 401); 4],
        ]
        .concat()
    );
    task.abort();
}
