//! Opt-in, direct mutual-TLS transport for the engine control HTTP surface.
//!
//! The default listener remains loopback HTTP. When the four
//! `APEXES_ENGINE_TLS_*_FILE` variables are configured together, this module
//! requires a client certificate chaining to the dedicated client CA and
//! checks the current CRL on every new TLS connection. Existing bearer-token
//! authorization remains an independent application-layer requirement.

use axum::{Router, body::Body};
use hyper::{Request, body::Incoming, server::conn::http1};
use hyper_util::rt::{TokioIo, TokioTimer};
use rustls::{
    RootCertStore, ServerConfig,
    pki_types::{CertificateDer, CertificateRevocationListDer, PrivateKeyDer, pem::PemObject},
    server::{NoServerSessionStorage, WebPkiClientVerifier},
};
use std::{
    env,
    fs::{self, OpenOptions},
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use thiserror::Error;
use tokio::{net::TcpListener, sync::Semaphore, time::timeout};
use tokio_rustls::TlsAcceptor;
use tower::ServiceExt;
use zeroize::Zeroizing;

const MAX_TLS_FILE_BYTES: usize = 256 * 1024;
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_TLS_CONNECTIONS: usize = 256;

const CERT_ENV: &str = "APEXES_ENGINE_TLS_CERT_FILE";
const KEY_ENV: &str = "APEXES_ENGINE_TLS_KEY_FILE";
const CLIENT_CA_ENV: &str = "APEXES_ENGINE_TLS_CLIENT_CA_FILE";
const CLIENT_CRL_ENV: &str = "APEXES_ENGINE_TLS_CLIENT_CRL_FILE";

#[derive(Debug, Error, PartialEq, Eq)]
pub enum TlsConfigError {
    #[error("all four APEXES_ENGINE_TLS_*_FILE settings must be set together")]
    Incomplete,
    #[error("TLS certificate bundle failed secure-file validation")]
    UnsafeFile,
    #[error("TLS certificate, private key, or trust bundle is invalid")]
    InvalidBundle,
    #[error("TLS client CA or revocation list is invalid or expired")]
    InvalidRevocation,
}

/// Fully validated, immutable server TLS configuration.
#[derive(Clone)]
pub struct EngineTlsConfig {
    server: Arc<ServerConfig>,
}

impl std::fmt::Debug for EngineTlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EngineTlsConfig")
            .field("mutual_tls_required", &true)
            .field("client_revocation_check", &true)
            .finish_non_exhaustive()
    }
}

impl EngineTlsConfig {
    /// Read the optional all-or-nothing environment configuration.
    pub fn from_env() -> Result<Option<Self>, TlsConfigError> {
        Self::from_lookup(|name| env::var_os(name))
    }

    fn from_lookup(
        lookup: impl FnMut(&str) -> Option<std::ffi::OsString>,
    ) -> Result<Option<Self>, TlsConfigError> {
        let values = [CERT_ENV, KEY_ENV, CLIENT_CA_ENV, CLIENT_CRL_ENV].map(lookup);
        if values.iter().all(Option::is_none) {
            return Ok(None);
        }
        if values.iter().any(Option::is_none) {
            return Err(TlsConfigError::Incomplete);
        }
        let paths = values.map(|value| PathBuf::from(value.expect("all values checked")));
        Self::from_paths(&paths[0], &paths[1], &paths[2], &paths[3]).map(Some)
    }

    /// Load one server certificate/key, a dedicated client CA and its CRL.
    /// Files must be absolute, owned by the effective user, singly linked,
    /// non-symlink regular files in a private parent directory. The server
    /// key must be mode 0400 or 0600.
    pub fn from_paths(
        server_cert: &Path,
        server_key: &Path,
        client_ca: &Path,
        client_crl: &Path,
    ) -> Result<Self, TlsConfigError> {
        let cert_pem = read_bundle_file(server_cert, false)?;
        let key_pem = Zeroizing::new(read_bundle_file(server_key, true)?);
        let ca_pem = read_bundle_file(client_ca, false)?;
        let crl_pem = read_bundle_file(client_crl, false)?;

        let cert_chain = parse_pem::<CertificateDer<'static>>(&cert_pem)
            .map_err(|_| TlsConfigError::InvalidBundle)?;
        if cert_chain.is_empty() || cert_chain.len() > 8 {
            return Err(TlsConfigError::InvalidBundle);
        }
        let private_key =
            PrivateKeyDer::from_pem_slice(&key_pem).map_err(|_| TlsConfigError::InvalidBundle)?;
        let client_roots = parse_pem::<CertificateDer<'static>>(&ca_pem)
            .map_err(|_| TlsConfigError::InvalidRevocation)?;
        if client_roots.len() != 1 {
            return Err(TlsConfigError::InvalidRevocation);
        }
        let crls = parse_pem::<CertificateRevocationListDer<'static>>(&crl_pem)
            .map_err(|_| TlsConfigError::InvalidRevocation)?;
        if crls.len() != 1 {
            return Err(TlsConfigError::InvalidRevocation);
        }

        let mut roots = RootCertStore::empty();
        roots
            .add(client_roots.into_iter().next().expect("one root"))
            .map_err(|_| TlsConfigError::InvalidRevocation)?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone())
                .with_crls(crls)
                .enforce_revocation_expiration()
                .build()
                .map_err(|_| TlsConfigError::InvalidRevocation)?;
        let builder = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|_| TlsConfigError::InvalidBundle)?;
        let mut server = builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(cert_chain, private_key)
            .map_err(|_| TlsConfigError::InvalidBundle)?;
        server.alpn_protocols = vec![b"http/1.1".to_vec()];
        // A new full handshake must present a currently valid client
        // certificate; do not let cached sessions or TLS 1.3 tickets bypass
        // a newly installed CRL. Restart the process to apply a new bundle.
        server.session_storage = Arc::new(NoServerSessionStorage {});
        server.send_tls13_tickets = 0;
        server.max_early_data_size = 0;
        Ok(Self {
            server: Arc::new(server),
        })
    }
}

fn parse_pem<T: PemObject>(bytes: &[u8]) -> Result<Vec<T>, ()> {
    let values = T::pem_slice_iter(bytes)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| ())?;
    if values.is_empty() {
        Err(())
    } else {
        Ok(values)
    }
}

#[cfg(unix)]
fn read_bundle_file(path: &Path, private: bool) -> Result<Vec<u8>, TlsConfigError> {
    if !path.is_absolute() {
        return Err(TlsConfigError::UnsafeFile);
    }
    let parent = path.parent().ok_or(TlsConfigError::UnsafeFile)?;
    let canonical_parent = parent
        .canonicalize()
        .map_err(|_| TlsConfigError::UnsafeFile)?;
    let file_name = path.file_name().ok_or(TlsConfigError::UnsafeFile)?;
    let canonical_path = canonical_parent.join(file_name);
    let parent_meta =
        fs::symlink_metadata(&canonical_parent).map_err(|_| TlsConfigError::UnsafeFile)?;
    if !parent_meta.is_dir()
        || parent_meta.uid() != rustix::process::geteuid().as_raw()
        || parent_meta.mode() & 0o022 != 0
    {
        return Err(TlsConfigError::UnsafeFile);
    }
    let mut options = OpenOptions::new();
    options
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK);
    let mut file = options
        .open(&canonical_path)
        .map_err(|_| TlsConfigError::UnsafeFile)?;
    let before = file.metadata().map_err(|_| TlsConfigError::UnsafeFile)?;
    if !before.is_file()
        || before.nlink() != 1
        || before.uid() != rustix::process::geteuid().as_raw()
        || before.len() == 0
        || before.len() > MAX_TLS_FILE_BYTES as u64
    {
        return Err(TlsConfigError::UnsafeFile);
    }
    if private {
        if !matches!(before.mode() & 0o777, 0o400 | 0o600) {
            return Err(TlsConfigError::UnsafeFile);
        }
    } else if before.mode() & 0o022 != 0 {
        return Err(TlsConfigError::UnsafeFile);
    }
    let mut bytes = Vec::with_capacity(before.len() as usize);
    (&mut file)
        .take((MAX_TLS_FILE_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| TlsConfigError::UnsafeFile)?;
    let after = file.metadata().map_err(|_| TlsConfigError::UnsafeFile)?;
    let named = fs::symlink_metadata(&canonical_path).map_err(|_| TlsConfigError::UnsafeFile)?;
    if bytes.len() != before.len() as usize
        || !same_file_identity(&before, &after)
        || !same_file_identity(&before, &named)
    {
        return Err(TlsConfigError::UnsafeFile);
    }
    Ok(bytes)
}

#[cfg(not(unix))]
fn read_bundle_file(_path: &Path, _private: bool) -> Result<Vec<u8>, TlsConfigError> {
    Err(TlsConfigError::UnsafeFile)
}

#[cfg(unix)]
fn same_file_identity(left: &std::fs::Metadata, right: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    left.dev() == right.dev()
        && left.ino() == right.ino()
        && left.nlink() == right.nlink()
        && left.uid() == right.uid()
        && left.size() == right.size()
        && left.mtime() == right.mtime()
        && left.mtime_nsec() == right.mtime_nsec()
        && left.ctime() == right.ctime()
        && left.ctime_nsec() == right.ctime_nsec()
}

#[cfg(not(unix))]
fn same_file_identity(left: &std::fs::Metadata, right: &std::fs::Metadata) -> bool {
    left.len() == right.len() && left.modified().ok() == right.modified().ok()
}

/// Serve an Axum router over mandatory client-authenticated TLS.
/// Handshakes are bounded and concurrent connections are capped. The
/// application router still performs its own bearer-token authorization.
pub async fn serve_mtls(
    listener: TcpListener,
    app: Router,
    config: EngineTlsConfig,
) -> std::io::Result<()> {
    let acceptor = TlsAcceptor::from(config.server);
    let connections = Arc::new(Semaphore::new(MAX_TLS_CONNECTIONS));
    loop {
        let (stream, peer) = listener.accept().await?;
        let Ok(permit) = Arc::clone(&connections).try_acquire_owned() else {
            tracing::warn!(%peer, "mTLS connection limit reached; refusing peer");
            drop(stream);
            continue;
        };
        let acceptor = acceptor.clone();
        let app = app.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let tls = match timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
                Ok(Ok(tls)) => tls,
                _ => {
                    tracing::debug!(%peer, "mTLS handshake refused or timed out");
                    return;
                }
            };
            let service = hyper::service::service_fn(move |request: Request<Incoming>| {
                let app = app.clone();
                async move { app.oneshot(request.map(Body::new)).await }
            });
            let connection = http1::Builder::new()
                .timer(TokioTimer::new())
                .keep_alive(true)
                .max_headers(32)
                .max_buf_size(16 * 1024)
                .header_read_timeout(Duration::from_secs(10))
                .serve_connection(TokioIo::new(tls), service)
                .with_upgrades();
            if connection.await.is_err() {
                tracing::debug!(%peer, "mTLS HTTP connection ended");
            }
        });
    }
}

#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_backtest::{ControlHandle, SessionSnapshot};
    use apexes_security::TokenSet;
    use rustls::{ClientConfig, RootCertStore, pki_types::ServerName};
    use std::{collections::HashMap, net::SocketAddr, process::Command};
    use tempfile::TempDir;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
    };
    use tokio_rustls::TlsConnector;

    fn empty_snapshot() -> SessionSnapshot {
        SessionSnapshot {
            positions: HashMap::new(),
            balances: HashMap::new(),
            equity: rust_decimal::Decimal::ZERO,
            realized_pnl: HashMap::new(),
            margin_status: HashMap::new(),
            params: HashMap::new(),
            paused: false,
            open_orders: Vec::new(),
            identity: None,
            evaluation: None,
            equity_history: Vec::new(),
            recent_orders: Vec::new(),
            price_history: HashMap::new(),
            equity_priced: true,
            risk_limits: None,
            operator_notice: None,
            timestamp: chrono::Utc::now(),
        }
    }

    fn make_fixture() -> (TempDir, PathBuf) {
        make_fixture_with_loopback(false)
    }

    fn make_fixture_with_loopback(loopback: bool) -> (TempDir, PathBuf) {
        let temp = TempDir::new().unwrap();
        let pki = temp.path().join("pki");
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let code = "import sys; sys.path.insert(0, 'scripts'); from mtls_fixture import create_fixture; create_fixture(sys.argv[1], sys.argv[2] == 'true')";
        let status = Command::new("python3")
            .args([
                "-c",
                code,
                pki.to_str().unwrap(),
                if loopback { "true" } else { "false" },
            ])
            .current_dir(root)
            .status()
            .unwrap();
        assert!(status.success(), "synthetic PKI fixture generation failed");
        (temp, pki)
    }

    fn client_config(pki: &Path, identity: Option<&str>, trust: &str) -> ClientConfig {
        let roots_pem = fs::read(pki.join(format!("{trust}.crt"))).unwrap();
        let roots = parse_pem::<CertificateDer<'static>>(&roots_pem).unwrap();
        let mut root_store = RootCertStore::empty();
        for root in roots {
            root_store.add(root).unwrap();
        }
        let builder = ClientConfig::builder().with_root_certificates(root_store);
        match identity {
            Some(identity) => {
                let cert = fs::read(pki.join(format!("{identity}.crt"))).unwrap();
                let key = fs::read(pki.join(format!("{identity}.key"))).unwrap();
                builder
                    .with_client_auth_cert(
                        parse_pem::<CertificateDer<'static>>(&cert).unwrap(),
                        PrivateKeyDer::from_pem_slice(&key).unwrap(),
                    )
                    .unwrap()
            }
            None => builder.with_no_client_auth(),
        }
    }

    async fn connect(
        address: SocketAddr,
        config: ClientConfig,
        hostname: &str,
    ) -> Result<tokio_rustls::client::TlsStream<TcpStream>, String> {
        let stream = TcpStream::connect(address)
            .await
            .map_err(|_| "connect".to_string())?;
        let name =
            ServerName::try_from(hostname.to_owned()).map_err(|_| "server name".to_string())?;
        TlsConnector::from(Arc::new(config))
            .connect(name, stream)
            .await
            .map_err(|_| "TLS handshake".to_string())
    }

    async fn get_metrics(
        address: SocketAddr,
        config: ClientConfig,
        token: Option<&str>,
    ) -> Result<String, String> {
        let mut stream = connect(address, config, "apexes-control.local").await?;
        let authorization = token
            .map(|value| format!("Authorization: Bearer {value}\r\n"))
            .unwrap_or_default();
        let request = format!(
            "GET /metrics HTTP/1.1\r\nHost: apexes-control.local\r\n{authorization}Connection: close\r\n\r\n"
        );
        stream
            .write_all(request.as_bytes())
            .await
            .map_err(|_| "write".to_string())?;
        let mut response = Vec::new();
        stream
            .read_to_end(&mut response)
            .await
            .map_err(|_| "read".to_string())?;
        Ok(String::from_utf8_lossy(&response).into_owned())
    }

    async fn websocket_upgrade(
        address: SocketAddr,
        config: ClientConfig,
        token: &str,
    ) -> Result<String, String> {
        let mut stream = connect(address, config, "apexes-control.local").await?;
        let request = format!(
            "GET /session/ws HTTP/1.1\r\nHost: apexes-control.local\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nAuthorization: Bearer {token}\r\n\r\n"
        );
        stream
            .write_all(request.as_bytes())
            .await
            .map_err(|_| "write".to_string())?;
        let mut response = Vec::new();
        while !response.ends_with(b"\r\n\r\n") {
            let mut byte = [0u8; 1];
            stream
                .read_exact(&mut byte)
                .await
                .map_err(|_| "read upgrade response".to_string())?;
            response.push(byte[0]);
            if response.len() > 16 * 1024 {
                return Err("oversized response headers".into());
            }
        }
        Ok(String::from_utf8_lossy(&response).into_owned())
    }

    #[tokio::test]
    async fn direct_engine_mtls_requires_valid_client_chain_crl_and_bearer() {
        let (_temp, pki) = make_fixture();
        let config = EngineTlsConfig::from_paths(
            &pki.join("server.crt"),
            &pki.join("server.key"),
            &pki.join("client-ca.crt"),
            &pki.join("client-ca.crl"),
        )
        .unwrap();
        let (_handle, command_tx, snapshot_rx) =
            ControlHandle::new(Duration::from_millis(500), empty_snapshot());
        let (stop_tx, _stop_rx) = tokio::sync::oneshot::channel();
        let app = crate::build_app_secured(
            command_tx,
            snapshot_rx,
            stop_tx,
            None,
            crate::ServerSecurity {
                tokens: Some(Arc::new(TokenSet::single("mtls-test-token-0123456789"))),
                audit: None,
            },
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(serve_mtls(listener, app, config));

        let valid = client_config(&pki, Some("valid"), "server-ca");
        let response = get_metrics(address, valid.clone(), Some("mtls-test-token-0123456789"))
            .await
            .unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        let upgrade = websocket_upgrade(
            address,
            client_config(&pki, Some("valid"), "server-ca"),
            "mtls-test-token-0123456789",
        )
        .await
        .unwrap();
        assert!(upgrade.starts_with("HTTP/1.1 101"), "{upgrade}");
        let unauthorized = get_metrics(address, valid, None).await.unwrap();
        assert!(unauthorized.starts_with("HTTP/1.1 401"), "{unauthorized}");

        for identity in [
            None,
            Some("foreign"),
            Some("expired"),
            Some("revoked"),
            Some("wrong-purpose"),
        ] {
            let client = client_config(&pki, identity, "server-ca");
            assert!(
                get_metrics(address, client, Some("mtls-test-token-0123456789"))
                    .await
                    .is_err(),
                "invalid client identity {identity:?} reached the HTTP application"
            );
        }
        assert!(
            connect(
                address,
                client_config(&pki, Some("valid"), "foreign-ca"),
                "apexes-control.local"
            )
            .await
            .is_err(),
            "untrusted server CA was accepted"
        );
        assert!(
            connect(
                address,
                client_config(&pki, Some("valid"), "server-ca"),
                "wrong-control.local"
            )
            .await
            .is_err(),
            "wrong server name was accepted"
        );
        server.abort();
    }

    // Exercise the actual headless collector through the existing Rust
    // server TLS/CRL implementation and named-token observation route.
    #[tokio::test]
    async fn fleet_collector_observes_direct_engine_mtls_with_revocation() {
        use sha2::{Digest, Sha256};
        let (temp, pki) = make_fixture_with_loopback(true);
        let config = EngineTlsConfig::from_paths(
            &pki.join("server.crt"),
            &pki.join("server.key"),
            &pki.join("client-ca.crt"),
            &pki.join("client-ca.crl"),
        )
        .unwrap();
        let mut snapshot = empty_snapshot();
        snapshot.identity = Some(apexes_backtest::SessionIdentity {
            session_id: "alpha".into(),
            mode: "paper".into(),
            network: None,
            strategy: "drift".into(),
            fee_label: None,
            equity_currency: Some("USDT".into()),
        });
        snapshot.equity = rust_decimal::Decimal::new(12345, 2);
        let (_handle, command_tx, snapshot_rx) =
            ControlHandle::new(Duration::from_millis(500), snapshot);
        let (stop_tx, _stop_rx) = tokio::sync::oneshot::channel();
        let app = crate::build_app_secured(
            command_tx,
            snapshot_rx,
            stop_tx,
            None,
            crate::ServerSecurity {
                tokens: Some(Arc::new(
                    TokenSet::from_spec("reader:viewer:mtls-test-token-0123456789").unwrap(),
                )),
                audit: None,
            },
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(serve_mtls(listener, app, config));
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let config_path = temp.path().join("fleet.json");
        let results = tokio::task::spawn_blocking(move || {
            let pin = |path: &Path| format!("{:x}", Sha256::digest(fs::read(path).unwrap()));
            let mut results = Vec::new();
            for (identity, trust, token) in [
                ("valid", "server-ca", "mtls-test-token-0123456789"),
                ("revoked", "server-ca", "mtls-test-token-0123456789"),
                ("expired", "server-ca", "mtls-test-token-0123456789"),
                ("foreign", "server-ca", "mtls-test-token-0123456789"),
                ("valid", "foreign-ca", "mtls-test-token-0123456789"),
                ("valid", "server-ca", "incorrect-token-0123456789"),
            ] {
                let ca = pki.join(format!("{trust}.crt"));
                let cert = pki.join(format!("{identity}.crt"));
                let key = pki.join(format!("{identity}.key"));
                let raw = serde_json::to_vec(&serde_json::json!({
                    "schema_version": 2, "sessions": [{
                        "session_id": "alpha", "mode": "paper", "network": null,
                        "endpoint": format!("https://{address}/session/observation"),
                        "token_env": "APEXES_FLEET_TOKEN_ALPHA",
                        "tls": {
                            "server_ca": {"path": ca, "sha256": pin(&ca)},
                            "client_cert": {"path": cert, "sha256": pin(&cert)},
                            "client_key": key,
                        }
                    }]
                }))
                .unwrap();
                fs::write(&config_path, &raw).unwrap();
                let output = Command::new("python3")
                    .arg("-B")
                    .arg(root.join("scripts/collect_fleet_observations.py"))
                    .arg("--config")
                    .arg(&config_path)
                    .arg("--config-sha256")
                    .arg(format!("{:x}", Sha256::digest(&raw)))
                    .env("APEXES_FLEET_TOKEN_ALPHA", token)
                    .output()
                    .unwrap();
                results.push(output);
            }
            results
        })
        .await
        .unwrap();
        server.abort();
        for (index, result) in results.iter().enumerate() {
            assert_eq!(
                result.status.code(),
                Some(if index == 0 { 0 } else { 2 }),
                "collector outcome {index}: {}",
                String::from_utf8_lossy(&result.stderr)
            );
            let receipt: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
            assert_eq!(
                receipt["counts"]["available"],
                if index == 0 { 1 } else { 0 }
            );
            assert_eq!(receipt["sessions"][0]["selected_transport"], "mutual_tls");
            if index == 0 {
                assert_eq!(receipt["subtotals"][0]["equity"], "123.45");
            } else {
                assert!(receipt["sessions"][0]["observation"].is_null());
            }
        }
    }

    #[test]
    fn tls_configuration_is_all_or_nothing_and_files_are_private() {
        assert!(EngineTlsConfig::from_lookup(|_| None).unwrap().is_none());
        assert_eq!(
            EngineTlsConfig::from_lookup(|name| {
                (name == CERT_ENV).then(|| "server.crt".into())
            })
            .unwrap_err(),
            TlsConfigError::Incomplete
        );

        let (_temp, pki) = make_fixture();
        let cert = pki.join("server.crt");
        let key = pki.join("server.key");
        let ca = pki.join("client-ca.crt");
        let crl = pki.join("client-ca.crl");
        let alias = pki.join("key-alias");
        fs::hard_link(&key, &alias).unwrap();
        assert_eq!(
            EngineTlsConfig::from_paths(&cert, &alias, &ca, &crl).unwrap_err(),
            TlsConfigError::UnsafeFile
        );
        fs::remove_file(alias).unwrap();
        let symlink = pki.join("key-symlink");
        #[cfg(unix)]
        std::os::unix::fs::symlink(&key, &symlink).unwrap();
        assert_eq!(
            EngineTlsConfig::from_paths(&cert, &symlink, &ca, &crl).unwrap_err(),
            TlsConfigError::UnsafeFile
        );
        fs::remove_file(symlink).unwrap();
        let mode = fs::metadata(&key).unwrap().permissions();
        let mut writable = mode.clone();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            writable.set_mode(0o644);
            fs::set_permissions(&key, writable).unwrap();
            assert_eq!(
                EngineTlsConfig::from_paths(&cert, &key, &ca, &crl).unwrap_err(),
                TlsConfigError::UnsafeFile
            );
            fs::set_permissions(&key, mode).unwrap();
        }
        assert!(EngineTlsConfig::from_paths(&cert, &key, &ca, &crl).is_ok());
        assert_eq!(
            EngineTlsConfig::from_paths(&cert, &pki.join("valid.key"), &ca, &crl).unwrap_err(),
            TlsConfigError::InvalidBundle,
            "a mismatched server certificate and private key must fail closed"
        );
        let values = std::collections::HashMap::from([
            (CERT_ENV, cert.as_os_str().to_owned()),
            (KEY_ENV, key.as_os_str().to_owned()),
            (CLIENT_CA_ENV, ca.as_os_str().to_owned()),
            (CLIENT_CRL_ENV, crl.as_os_str().to_owned()),
        ]);
        assert!(
            EngineTlsConfig::from_lookup(|name| values.get(name).cloned())
                .unwrap()
                .is_some()
        );
    }
}
