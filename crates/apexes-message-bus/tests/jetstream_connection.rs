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
        "host: 127.0.0.1\nport: {port}\nauthorization {{ token: \"{token}\" }}\n         tls {{ cert_file: \"{}\"; key_file: \"{}\"; timeout: 3 }}\n         jetstream {{ store_dir: \"{}\"; max_mem_store: 16MB; max_file_store: 64MB }}\n",
        root.path().join("server.pem").display(),
        root.path().join("server.key").display(),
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
        .connect()
        .await
        .unwrap();
    let js = async_nats::jetstream::new(client);
    js.query_account().await.unwrap();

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
