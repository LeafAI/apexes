//! Verify the shared connection policy against a private CA and real broker.
use apexes_message_bus::connection::ConnectionConfig;
use std::{
    net::TcpListener,
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn openssl(directory: &Path, args: &[&str]) {
    let output = Command::new("openssl")
        .current_dir(directory)
        .args(args)
        .output()
        .unwrap();
    assert!(output.status.success(), "certificate generation failed");
}

#[tokio::test]
#[ignore = "requires pinned NATS and openssl; scripts/check_jetstream.sh --rust"]
async fn private_ca_and_explicit_pool() {
    let root = tempfile::tempdir().unwrap();
    openssl(
        root.path(),
        &[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=Apexes isolated test CA",
            "-keyout",
            "ca.key",
            "-out",
            "ca.pem",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
        ],
    );
    openssl(
        root.path(),
        &[
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=apexes-test-broker",
            "-keyout",
            "server.key",
            "-out",
            "server.csr",
        ],
    );
    std::fs::write(root.path().join("extensions"),
        "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectAltName=IP:127.0.0.1\n").unwrap();
    openssl(
        root.path(),
        &[
            "x509",
            "-req",
            "-in",
            "server.csr",
            "-CA",
            "ca.pem",
            "-CAkey",
            "ca.key",
            "-CAcreateserial",
            "-days",
            "1",
            "-extfile",
            "extensions",
            "-out",
            "server.pem",
        ],
    );
    // A direct-issued client identity is required by the broker's TLS policy.
    openssl(
        root.path(),
        &[
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=apexes-test-client",
            "-keyout",
            "client.key",
            "-out",
            "client.csr",
        ],
    );
    std::fs::write(root.path().join("client-extensions"), "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=clientAuth\n").unwrap();
    openssl(
        root.path(),
        &[
            "x509",
            "-req",
            "-in",
            "client.csr",
            "-CA",
            "ca.pem",
            "-CAkey",
            "ca.key",
            "-CAcreateserial",
            "-days",
            "1",
            "-extfile",
            "client-extensions",
            "-out",
            "client.pem",
        ],
    );

    let reserved = TcpListener::bind("127.0.0.1:0").unwrap();
    let stalled_port = reserved.local_addr().unwrap().port();
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let token = format!(
        "apexes-test-{}",
        root.path().file_name().unwrap().to_str().unwrap()
    );
    let config = root.path().join("nats.conf");
    std::fs::write(&config, format!(
        "host: 127.0.0.1\nport: {port}\nauthorization {{ token: \"{token}\" }}\n         tls {{ cert_file: \"{}\"; key_file: \"{}\"; ca_file: \"{}\"; verify: true; timeout: 3 }}\n         jetstream {{ store_dir: \"{}\"; max_mem_store: 16MB; max_file_store: 64MB }}\n",
        root.path().join("server.pem").display(),
        root.path().join("server.key").display(),
        root.path().join("ca.pem").display(),
        root.path().join("store").display(),
    )).unwrap();
    let mut server = Server(
        Command::new(std::env::var_os("APEXES_TEST_NATS_SERVER").unwrap())
            .arg("-c")
            .arg(&config)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let endpoint = format!("tls://127.0.0.1:{port}");
    let ca = root.path().join("ca.pem");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(
                server.0.try_wait().unwrap().is_none(),
                "isolated TLS broker exited"
            );
            if tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .is_ok()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();

    // Actual Rust connection policy; first endpoint is a reserved listener
    // that never sends NATS INFO. The second is the trusted broker.
    let pool = format!("tls://127.0.0.1:{stalled_port},{endpoint}");
    let client = ConnectionConfig::new(&pool, token.clone(), Some(ca.clone()))
        .unwrap()
        .with_client_certificate(
            root.path().join("client.pem"),
            root.path().join("client.key"),
        )
        .unwrap()
        .connect()
        .await
        .unwrap();
    let js = async_nats::jetstream::new(client);
    js.query_account().await.unwrap();

    // Broker-side client authentication rejects absent and wrong-purpose identities.
    assert!(
        ConnectionConfig::new(&endpoint, token.clone(), Some(ca.clone()))
            .unwrap()
            .connect()
            .await
            .is_err()
    );
    assert!(
        ConnectionConfig::new(&endpoint, token.clone(), Some(ca.clone()))
            .unwrap()
            .with_client_certificate(
                root.path().join("server.pem"),
                root.path().join("server.key")
            )
            .unwrap()
            .connect()
            .await
            .is_err()
    );

    // No implicit trust in a privately issued leaf, no hostname bypass,
    // and no successful connection using an incorrect token.
    assert!(
        ConnectionConfig::new(&endpoint, token.clone(), None)
            .unwrap()
            .connect()
            .await
            .is_err()
    );
    assert!(
        ConnectionConfig::new(
            &format!("tls://localhost:{port}"),
            token.clone(),
            Some(ca.clone())
        )
        .unwrap()
        .connect()
        .await
        .is_err()
    );
    assert!(
        ConnectionConfig::new(&endpoint, "incorrect-test-token".into(), Some(ca))
            .unwrap()
            .connect()
            .await
            .is_err()
    );
    drop(reserved);
}

#[tokio::test]
#[ignore = "requires pinned NATS; scripts/check_jetstream.sh --rust"]
async fn scoped_runtime_users_can_publish_pull_and_ack() {
    use apexes_core::{MarketEvent, Venue};
    use apexes_message_bus::{
        durable::DurableScope, jetstream::JetStreamPublisher, jetstream_consumer::JetStreamConsumer,
    };
    use async_nats::jetstream::{
        consumer::pull,
        stream::{Config, DiscardPolicy, StorageType},
    };
    let root = tempfile::tempdir().unwrap();
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let secret = |role: &str| {
        format!(
            "isolated-{}-{role}",
            root.path().file_name().unwrap().to_str().unwrap()
        )
    };
    let config = root.path().join("nats.conf");
    std::fs::write(
        root.path().join("accounts.conf"),
        include_str!("../../../deploy/jetstream/accounts.conf"),
    )
    .unwrap();
    std::fs::write(&config, format!(
        "host: 127.0.0.1\nport: {port}\njetstream {{ store_dir: \"{}\"; max_mem_store: 16MB; max_file_store: 128MB }}\ninclude accounts.conf\n",
        root.path().join("store").display(),
    )).unwrap();
    let mut command = Command::new(std::env::var_os("APEXES_TEST_NATS_SERVER").unwrap());
    command
        .arg("-c")
        .arg(&config)
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    for network in ["testnet", "mainnet"] {
        for role in ["admin", "capture", "inbox"] {
            command.env(
                format!(
                    "APEXES_{}_{}_PASSWORD",
                    network.to_uppercase(),
                    role.to_uppercase()
                ),
                secret(&format!("{network}_{role}")),
            );
        }
    }
    let mut server = Server(command.spawn().unwrap());
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(
                server.0.try_wait().unwrap().is_none(),
                "isolated account broker exited"
            );
            if tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .is_ok()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();

    let endpoint = format!("nats://127.0.0.1:{port}");
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/durable-trade-v1.json")).unwrap();
    let event: MarketEvent = serde_json::from_value(fixture["event"].clone()).unwrap();
    tokio::time::timeout(Duration::from_secs(45), async {
        for network in ["testnet", "mainnet"] {
            let admin = format!("{network}_admin");
            let capture = format!("{network}_capture");
            let inbox = format!("{network}_inbox");
            let name = format!("binance-{network}-btc-01");
            let scope =
                DurableScope::new(name.clone(), name.clone(), Venue::Binance, "BTCUSDT".into())
                    .unwrap();
            let admin = ConnectionConfig::new_user(&endpoint, admin.clone(), secret(&admin), None)
                .unwrap()
                .connect()
                .await
                .unwrap();
            let js = async_nats::jetstream::new(admin);
            let mut stream = js
                .create_stream(Config {
                    name: name.clone(),
                    subjects: vec![scope.subject()],
                    storage: StorageType::File,
                    discard: DiscardPolicy::New,
                    max_messages: 16,
                    max_bytes: 1024 * 1024,
                    max_message_size: 256 * 1024,
                    max_age: Duration::from_secs(3600),
                    duplicate_window: Duration::from_secs(60),
                    ..Default::default()
                })
                .await
                .unwrap();
            stream
                .create_consumer(pull::Config {
                    durable_name: Some("paper-01".into()),
                    filter_subject: scope.subject(),
                    max_ack_pending: 1,
                    max_deliver: -1,
                    ack_wait: Duration::from_secs(5),
                    ..Default::default()
                })
                .await
                .unwrap();
            let capture =
                ConnectionConfig::new_user(&endpoint, capture.clone(), secret(&capture), None)
                    .unwrap()
                    .connect()
                    .await
                    .unwrap();
            let capture_js = async_nats::jetstream::new(capture.clone());
            assert_eq!(
                capture_js
                    .get_stream(&name)
                    .await
                    .unwrap()
                    .cached_info()
                    .config
                    .subjects,
                vec![scope.subject()]
            );
            let publisher =
                JetStreamPublisher::new(capture.clone(), Duration::from_secs(3)).unwrap();
            let prepared = scope.prepare(1, event.clone()).unwrap();
            assert_eq!(
                prepared.publish(&publisher).await.unwrap().stream_sequence,
                1
            );

            // Capture may look up its stream, but must not bind the pull durable.
            assert!(
                JetStreamConsumer::bind(
                    capture,
                    scope.clone(),
                    "paper-01".into(),
                    Duration::from_secs(3)
                )
                .await
                .is_err()
            );
            let inbox = ConnectionConfig::new_user(&endpoint, inbox.clone(), secret(&inbox), None)
                .unwrap()
                .connect()
                .await
                .unwrap();
            let forbidden = JetStreamPublisher::new(inbox.clone(), Duration::from_secs(2)).unwrap();
            assert!(
                scope
                    .prepare(2, event.clone())
                    .unwrap()
                    .publish(&forbidden)
                    .await
                    .is_err()
            );
            let mut consumer = JetStreamConsumer::bind(
                inbox,
                scope.clone(),
                "paper-01".into(),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
            let delivery = consumer.next().await.unwrap().unwrap();
            assert_eq!(delivery.sequence(), 1);
            assert_eq!(delivery.event(), &event);
            delivery.ack().await.unwrap();
            assert_eq!(stream.info().await.unwrap().state.messages, 1);
            let durable: async_nats::jetstream::consumer::PullConsumer =
                stream.get_consumer("paper-01").await.unwrap();
            assert_eq!(durable.cached_info().ack_floor.stream_sequence, 1);
        }
    })
    .await
    .unwrap();
}
