//! Explicit Ed25519 custody binding. No private key enters this client.
//! Provider authorization and hardware attestation are external concerns.

use base64::Engine;
use ring::signature::{ED25519, UnparsedPublicKey};
use serde::{Deserialize, Serialize};
use std::io::Read;
use std::time::Duration;
use zeroize::Zeroizing;

pub const MAX_MESSAGE_BYTES: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Purpose {
    BinanceSubscription,
    SolanaMessage,
}

impl Purpose {
    pub fn code(self) -> u8 {
        match self {
            Self::BinanceSubscription => 1,
            Self::SolanaMessage => 2,
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct KeyBinding {
    version: String,
    public_key: [u8; 32],
    purpose: Purpose,
}

impl std::fmt::Debug for KeyBinding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyBinding")
            .field("purpose", &self.purpose)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    InvalidBinding,
    InvalidMessage,
    Unavailable,
    InvalidSignature,
    RotationConflict,
    InvalidApproval,
    JournalUnavailable,
    JournalCorrupt,
    AuditUnavailable,
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidBinding => "invalid custody binding",
            Self::InvalidMessage => "invalid signing message",
            Self::Unavailable => "custody unavailable or refused",
            Self::InvalidSignature => "custody signature verification failed",
            Self::RotationConflict => "custody rotation refused",
            Self::InvalidApproval => "custody rotation approval refused",
            Self::JournalUnavailable => "custody rotation journal unavailable",
            Self::JournalCorrupt => "custody rotation journal corrupt",
            Self::AuditUnavailable => "custody audit unavailable",
        })
    }
}

impl std::error::Error for Refusal {}

impl KeyBinding {
    pub fn new(version: String, public_key: [u8; 32], purpose: Purpose) -> Result<Self, Refusal> {
        if version.is_empty()
            || version.len() > 64
            || !version
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
            || public_key == [0; 32]
        {
            return Err(Refusal::InvalidBinding);
        }
        Ok(Self {
            version,
            public_key,
            purpose,
        })
    }

    pub fn version(&self) -> &str {
        &self.version
    }

    pub fn purpose(&self) -> Purpose {
        self.purpose
    }

    pub(crate) fn public_key(&self) -> &[u8; 32] {
        &self.public_key
    }

    /// Verify the exact message, not a hash or a signature over a broker envelope.
    pub fn verify(&self, message: &[u8], signature: &[u8; 64]) -> Result<(), Refusal> {
        UnparsedPublicKey::new(&ED25519, self.public_key)
            .verify(message, signature)
            .map_err(|_| Refusal::InvalidSignature)
    }

    /// Prepare a new immutable binding. An independently verified old binding
    /// must match; rotation never mutates an in-flight signer.
    pub fn rotate(&self, expected: &Self, next: Self) -> Result<Self, Refusal> {
        if self != expected
            || next.version == self.version
            || next.public_key == self.public_key
            || next.purpose != self.purpose
        {
            return Err(Refusal::RotationConflict);
        }
        Ok(next)
    }
}

pub trait Provider: Send + Sync {
    fn sign(&self, binding: &KeyBinding, message: &[u8]) -> Result<[u8; 64], Refusal>;
}

const KMS_RESPONSE_LIMIT: usize = 4096;
const KMS_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Serialize)]
struct KmsSignRequest<'a> {
    algorithm: &'static str,
    purpose: &'static str,
    key_version: &'a str,
    message_base64: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KmsSignResponse {
    key_version: String,
    signature_base64: String,
}

/// HTTP adapter for an independently operated KMS/HSM signing gateway.
///
/// The gateway contract is intentionally narrow: accept the exact message
/// bytes and immutable provider key-version, then return one raw Ed25519
/// signature. The public key remains pinned in [`KeyBinding`] and every
/// returned signature is verified locally by [`VerifiedSigner`]. This type
/// never accepts or stores private-key material.
pub struct HttpKmsProvider {
    endpoint: reqwest::Url,
    key_version: String,
    bearer_token: Zeroizing<String>,
    client: Option<reqwest::blocking::Client>,
}

impl std::fmt::Debug for HttpKmsProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpKmsProvider")
            .field("configured", &true)
            .finish_non_exhaustive()
    }
}

impl HttpKmsProvider {
    /// Construct a provider for a single immutable key version.
    ///
    /// HTTPS is mandatory except for loopback HTTP endpoints used by local
    /// broker deployments and tests. Redirects and ambient proxies are
    /// disabled so the bearer token cannot be forwarded to another host.
    pub fn new(
        endpoint: &str,
        key_version: impl Into<String>,
        bearer_token: String,
    ) -> Result<Self, Refusal> {
        let endpoint = reqwest::Url::parse(endpoint).map_err(|_| Refusal::InvalidBinding)?;
        let host = endpoint.host_str().unwrap_or_default();
        let loopback = host == "localhost"
            || host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|address| address.is_loopback());
        if (endpoint.scheme() != "https" && !(endpoint.scheme() == "http" && loopback))
            || endpoint.username() != ""
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(Refusal::InvalidBinding);
        }
        let key_version = key_version.into();
        if !valid_key_version(&key_version)
            || !(16..=4096).contains(&bearer_token.len())
            || !bearer_token.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return Err(Refusal::InvalidBinding);
        }
        // reqwest's blocking client internally creates a Tokio runtime and
        // refuses to initialize it from within an async executor. Construct
        // it on a plain worker so callers may configure custody at startup
        // from either sync or async application code.
        let builder = std::thread::Builder::new()
            .name("apexes-kms-client-init".into())
            .spawn(|| {
                reqwest::blocking::Client::builder()
                    .connect_timeout(Duration::from_secs(1))
                    .timeout(KMS_TIMEOUT)
                    .redirect(reqwest::redirect::Policy::none())
                    .no_proxy()
                    .build()
            })
            .map_err(|_| Refusal::Unavailable)?;
        let client = builder
            .join()
            .map_err(|_| Refusal::Unavailable)?
            .map_err(|_| Refusal::Unavailable)?;
        Ok(Self {
            endpoint,
            key_version,
            bearer_token: Zeroizing::new(bearer_token),
            client: Some(client),
        })
    }
}

impl Drop for HttpKmsProvider {
    fn drop(&mut self) {
        let Some(client) = self.client.take() else {
            return;
        };
        // reqwest's blocking client owns a Tokio runtime. Dropping it from an
        // async executor panics, so move its destructor to a plain OS thread.
        let holder = std::sync::Arc::new(std::sync::Mutex::new(Some(client)));
        let worker_holder = std::sync::Arc::clone(&holder);
        match std::thread::Builder::new()
            .name("apexes-kms-client-drop".into())
            .spawn(move || {
                let client = worker_holder
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
                drop(client);
            }) {
            Ok(worker) => {
                let _ = worker.join();
            }
            Err(_) => {
                // Do not trigger reqwest's async-context destructor on thread
                // creation failure; a bounded process-lifetime leak is safer.
                let _ = std::sync::Arc::into_raw(holder);
            }
        }
    }
}

fn valid_key_version(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

impl Provider for HttpKmsProvider {
    fn sign(&self, binding: &KeyBinding, message: &[u8]) -> Result<[u8; 64], Refusal> {
        if message.is_empty() || message.len() > MAX_MESSAGE_BYTES {
            return Err(Refusal::InvalidMessage);
        }
        if binding.version() != self.key_version {
            return Err(Refusal::InvalidBinding);
        }
        let purpose = match binding.purpose() {
            Purpose::BinanceSubscription => "binance_subscription",
            Purpose::SolanaMessage => "solana_message",
        };
        let request = KmsSignRequest {
            algorithm: "Ed25519",
            purpose,
            key_version: binding.version(),
            message_base64: base64::engine::general_purpose::STANDARD.encode(message),
        };
        let client = self.client.as_ref().ok_or(Refusal::Unavailable)?;
        let response = client
            .post(self.endpoint.clone())
            .bearer_auth(self.bearer_token.as_str())
            .json(&request)
            .send()
            .map_err(|_| Refusal::Unavailable)?;
        if response.status() != reqwest::StatusCode::OK {
            return Err(Refusal::Unavailable);
        }
        if !response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.split(';').next() == Some("application/json"))
        {
            return Err(Refusal::Unavailable);
        }
        if response
            .content_length()
            .is_some_and(|length| length > KMS_RESPONSE_LIMIT as u64)
        {
            return Err(Refusal::Unavailable);
        }
        let mut bytes = Vec::new();
        response
            .take((KMS_RESPONSE_LIMIT + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(|_| Refusal::Unavailable)?;
        if bytes.is_empty() || bytes.len() > KMS_RESPONSE_LIMIT {
            return Err(Refusal::Unavailable);
        }
        let decoded: KmsSignResponse =
            serde_json::from_slice(&bytes).map_err(|_| Refusal::Unavailable)?;
        if decoded.key_version != self.key_version {
            return Err(Refusal::InvalidBinding);
        }
        let signature = base64::engine::general_purpose::STANDARD
            .decode(decoded.signature_base64)
            .map_err(|_| Refusal::InvalidSignature)?;
        signature.try_into().map_err(|_| Refusal::InvalidSignature)
    }
}

pub struct VerifiedSigner<P> {
    binding: KeyBinding,
    provider: P,
    audit: Option<std::sync::Arc<crate::AuditLog>>,
}

impl<P: Provider> VerifiedSigner<P> {
    pub fn new(binding: KeyBinding, provider: P) -> Self {
        Self {
            binding,
            provider,
            audit: None,
        }
    }

    /// When enabled, refuse to deliver a signature without a durably
    /// acknowledged audit record. This cannot undo provider side effects.
    pub fn with_audit(mut self, audit: std::sync::Arc<crate::AuditLog>) -> Self {
        self.audit = Some(audit);
        self
    }

    fn record(&self, purpose: Purpose, outcome: &'static str) -> Result<(), Refusal> {
        if let Some(audit) = &self.audit {
            audit
                .try_record(
                    "custody",
                    "signature",
                    &serde_json::json!({
                        "purpose": purpose.code(),
                        "outcome": outcome
                    }),
                )
                .map_err(|_| Refusal::AuditUnavailable)?;
        }
        Ok(())
    }

    pub fn binding(&self) -> &KeyBinding {
        &self.binding
    }

    pub fn sign(&self, purpose: Purpose, message: &[u8]) -> Result<[u8; 64], Refusal> {
        if purpose != self.binding.purpose
            || message.is_empty()
            || message.len() > MAX_MESSAGE_BYTES
        {
            self.record(purpose, "invalid_message")?;
            return Err(Refusal::InvalidMessage);
        }
        self.record(purpose, "requested")?;
        let result = self
            .provider
            .sign(&self.binding, message)
            .and_then(|signature| {
                self.binding.verify(message, &signature)?;
                Ok(signature)
            });
        self.record(
            purpose,
            match &result {
                Ok(_) => "verified",
                Err(Refusal::InvalidSignature) => "invalid_signature",
                Err(_) => "refused",
            },
        )?;
        result
    }
}

/// Unix-domain transport for a separately managed HSM/KMS broker.
/// The operator must restrict socket access and authorize purpose and key
/// version at the broker. Signatures are independently verified by the client.
#[cfg(unix)]
pub mod broker {
    use super::{KeyBinding, MAX_MESSAGE_BYTES, Provider, Refusal};
    use socket2::{Domain, SockAddr, Socket, Type};
    use std::io::{Read, Write};
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    use std::os::unix::net::UnixStream;
    use std::path::PathBuf;
    use std::time::{Duration, Instant};

    const TIMEOUT: Duration = Duration::from_secs(2);

    pub struct LocalBroker {
        socket: PathBuf,
        expected_uid: u32,
    }

    impl LocalBroker {
        pub fn new(socket: PathBuf, expected_uid: u32) -> Result<Self, Refusal> {
            if !cfg!(any(target_os = "linux", target_os = "macos"))
                || !socket.is_absolute()
                || expected_uid == u32::MAX
            {
                return Err(Refusal::InvalidBinding);
            }
            SockAddr::unix(&socket).map_err(|_| Refusal::InvalidBinding)?;
            Ok(Self {
                socket,
                expected_uid,
            })
        }
    }

    #[cfg(target_os = "linux")]
    fn peer_uid(stream: &UnixStream) -> Result<u32, Refusal> {
        rustix::net::sockopt::socket_peercred(stream)
            .map(|credentials| credentials.uid.as_raw())
            .map_err(|_| Refusal::Unavailable)
    }

    #[cfg(target_os = "macos")]
    fn peer_uid(stream: &UnixStream) -> Result<u32, Refusal> {
        use std::os::fd::AsRawFd;
        let (mut uid, mut gid) = (0, 0);
        // SAFETY: the stream owns a live descriptor and both output pointers
        // reference initialized, writable uid_t/gid_t storage for this call.
        if unsafe { libc::getpeereid(stream.as_raw_fd(), &mut uid, &mut gid) } != 0 {
            return Err(Refusal::Unavailable);
        }
        Ok(uid)
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    fn peer_uid(_: &UnixStream) -> Result<u32, Refusal> {
        Err(Refusal::Unavailable)
    }

    fn authenticate_peer(stream: &UnixStream, expected_uid: u32) -> Result<(), Refusal> {
        if peer_uid(stream)? != expected_uid {
            return Err(Refusal::Unavailable);
        }
        Ok(())
    }

    #[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
    #[test]
    fn kernel_peer_identity_must_match() {
        let (client, _peer) = UnixStream::pair().unwrap();
        let uid = rustix::process::geteuid().as_raw();
        assert_eq!(authenticate_peer(&client, uid), Ok(()));
        assert_eq!(
            authenticate_peer(&client, uid ^ 1),
            Err(Refusal::Unavailable)
        );
    }

    fn socket_identity(
        path: &std::path::Path,
        expected_uid: u32,
    ) -> Result<(u64, u64, u32, i64, i64), Refusal> {
        let meta = std::fs::symlink_metadata(path).map_err(|_| Refusal::Unavailable)?;
        // Group access can be necessary for a distinct client UID. The
        // operator controls group membership; never allow other-user access.
        if !meta.file_type().is_socket()
            || meta.uid() != expected_uid
            || meta.nlink() != 1
            || meta.mode() & 0o007 != 0
        {
            return Err(Refusal::Unavailable);
        }
        Ok((
            meta.dev(),
            meta.ino(),
            meta.mode(),
            meta.ctime(),
            meta.ctime_nsec(),
        ))
    }

    fn remaining(deadline: Instant) -> Result<Duration, Refusal> {
        deadline
            .checked_duration_since(Instant::now())
            .filter(|duration| !duration.is_zero())
            .ok_or(Refusal::Unavailable)
    }

    impl Provider for LocalBroker {
        fn sign(&self, binding: &KeyBinding, message: &[u8]) -> Result<[u8; 64], Refusal> {
            if message.is_empty() || message.len() > MAX_MESSAGE_BYTES {
                return Err(Refusal::InvalidMessage);
            }
            // Fixed binary protocol; no text payload or provider diagnostics in errors.
            // Request: "AXS1", purpose, version length (u8), message length
            // (u32 BE), version bytes, message. Response: 0 + 64 signature bytes.
            let version = binding.version().as_bytes();
            let mut request = Vec::with_capacity(10 + version.len() + message.len());
            request.extend_from_slice(b"AXS1");
            request.push(binding.purpose().code());
            request.push(version.len() as u8);
            request.extend_from_slice(&(message.len() as u32).to_be_bytes());
            request.extend_from_slice(version);
            request.extend_from_slice(message);
            let deadline = Instant::now() + TIMEOUT;
            let identity = socket_identity(&self.socket, self.expected_uid)?;
            let socket =
                Socket::new(Domain::UNIX, Type::STREAM, None).map_err(|_| Refusal::Unavailable)?;
            socket
                .connect_timeout(
                    &SockAddr::unix(&self.socket).map_err(|_| Refusal::Unavailable)?,
                    remaining(deadline)?,
                )
                .map_err(|_| Refusal::Unavailable)?;
            let mut stream: UnixStream = socket.into();
            authenticate_peer(&stream, self.expected_uid)?;
            if socket_identity(&self.socket, self.expected_uid)? != identity {
                return Err(Refusal::Unavailable);
            }
            let mut sent = 0;
            while sent < request.len() {
                stream
                    .set_write_timeout(Some(remaining(deadline)?))
                    .map_err(|_| Refusal::Unavailable)?;
                let n = stream
                    .write(&request[sent..])
                    .map_err(|_| Refusal::Unavailable)?;
                if n == 0 {
                    return Err(Refusal::Unavailable);
                }
                sent += n;
            }
            let mut response = [0u8; 65];
            let mut read = 0;
            while read < response.len() {
                stream
                    .set_read_timeout(Some(remaining(deadline)?))
                    .map_err(|_| Refusal::Unavailable)?;
                let n = stream
                    .read(&mut response[read..])
                    .map_err(|_| Refusal::Unavailable)?;
                if n == 0 || response[0] != 0 {
                    return Err(Refusal::Unavailable);
                }
                read += n;
            }
            remaining(deadline)?;
            let mut signature = [0; 64];
            signature.copy_from_slice(&response[1..]);
            Ok(signature)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ring::signature::{Ed25519KeyPair, KeyPair};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Fixture {
        pair: Ed25519KeyPair,
        calls: AtomicUsize,
    }

    impl Fixture {
        fn new(seed: u8) -> Self {
            Self {
                pair: Ed25519KeyPair::from_seed_unchecked(&[seed; 32]).unwrap(),
                calls: AtomicUsize::new(0),
            }
        }

        fn binding(&self, version: &str, purpose: Purpose) -> KeyBinding {
            KeyBinding::new(
                version.into(),
                self.pair.public_key().as_ref().try_into().unwrap(),
                purpose,
            )
            .unwrap()
        }
    }

    impl Provider for Fixture {
        fn sign(&self, _: &KeyBinding, message: &[u8]) -> Result<[u8; 64], Refusal> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(self.pair.sign(message).as_ref().try_into().unwrap())
        }
    }

    fn serve_kms_once(
        status: u16,
        content_type: &str,
        body: Vec<u8>,
        location: Option<&str>,
    ) -> (String, std::thread::JoinHandle<String>) {
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;
        use std::time::Duration;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}/sign", listener.local_addr().unwrap());
        let content_type = content_type.to_owned();
        let location = location.map(str::to_owned);
        let worker = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut headers = String::new();
            let mut content_length = 0usize;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    content_length = value.trim().parse().unwrap();
                }
                headers.push_str(&line);
            }
            let mut request_body = vec![0; content_length];
            reader.read_exact(&mut request_body).unwrap();
            let mut response = format!(
                "HTTP/1.1 {status} Test\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n",
                body.len()
            );
            if let Some(location) = location {
                response.push_str(&format!("Location: {location}\r\n"));
            }
            response.push_str("\r\n");
            stream.write_all(response.as_bytes()).unwrap();
            stream.write_all(&body).unwrap();
            headers
        });
        (endpoint, worker)
    }

    #[test]
    fn kms_provider_signs_exact_message_with_pinned_version_and_purpose() {
        let key = Ed25519KeyPair::from_seed_unchecked(&[41; 32]).unwrap();
        let public: [u8; 32] = key.public_key().as_ref().try_into().unwrap();
        let binding =
            KeyBinding::new("kms-wallet-v7".into(), public, Purpose::SolanaMessage).unwrap();
        let signature_key = Ed25519KeyPair::from_seed_unchecked(&[41; 32]).unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}/sign", listener.local_addr().unwrap());
        let worker = std::thread::spawn(move || {
            use std::io::{BufRead, BufReader, Read, Write};
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut headers = String::new();
            let mut length = 0usize;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
                headers.push_str(&line);
            }
            let mut raw = vec![0; length];
            reader.read_exact(&mut raw).unwrap();
            let request: serde_json::Value = serde_json::from_slice(&raw).unwrap();
            assert_eq!(request["algorithm"], "Ed25519");
            assert_eq!(request["purpose"], "solana_message");
            assert_eq!(request["key_version"], "kms-wallet-v7");
            let message = base64::engine::general_purpose::STANDARD
                .decode(request["message_base64"].as_str().unwrap())
                .unwrap();
            assert_eq!(message, b"exact wallet message bytes");
            let signature = signature_key.sign(&message);
            let response_body = serde_json::json!({
                "key_version": "kms-wallet-v7",
                "signature_base64": base64::engine::general_purpose::STANDARD.encode(signature.as_ref()),
            }).to_string();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                response_body.len(),
                response_body
            );
            stream.write_all(response.as_bytes()).unwrap();
            headers
        });
        let provider = HttpKmsProvider::new(
            &endpoint,
            "kms-wallet-v7",
            "kms-token-not-for-logs-123".into(),
        )
        .unwrap();
        let provider_debug = format!("{provider:?}");
        let signer = VerifiedSigner::new(binding.clone(), provider);
        let message = b"exact wallet message bytes";
        let signature = signer.sign(Purpose::SolanaMessage, message).unwrap();
        binding.verify(message, &signature).unwrap();
        let headers = worker.join().unwrap();
        assert!(
            headers
                .to_ascii_lowercase()
                .contains("authorization: bearer kms-token-not-for-logs-123")
        );
        assert!(!provider_debug.contains("kms-token-not-for-logs-123"));
    }

    #[test]
    fn kms_provider_rejects_key_version_mismatch_before_network_access() {
        use std::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!("http://{}/sign", listener.local_addr().unwrap());
        let provider =
            HttpKmsProvider::new(&endpoint, "kms-v2", "kms-token-not-for-logs-123".into()).unwrap();
        let binding = Fixture::new(42).binding("kms-v1", Purpose::SolanaMessage);
        assert_eq!(
            provider.sign(&binding, b"message"),
            Err(Refusal::InvalidBinding)
        );
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    #[test]
    fn kms_provider_refuses_non_success_and_redirect_responses() {
        for (status, location) in [(401, None), (302, Some("https://attacker.invalid/collect"))] {
            let (endpoint, worker) =
                serve_kms_once(status, "application/json", b"{}".to_vec(), location);
            let provider =
                HttpKmsProvider::new(&endpoint, "kms-v1", "kms-token-not-for-logs-123".into())
                    .unwrap();
            let binding = Fixture::new(43).binding("kms-v1", Purpose::SolanaMessage);
            assert_eq!(
                provider.sign(&binding, b"message"),
                Err(Refusal::Unavailable)
            );
            assert!(
                worker
                    .join()
                    .unwrap()
                    .to_ascii_lowercase()
                    .contains("authorization: bearer")
            );
        }
    }

    #[test]
    fn kms_provider_refuses_mismatched_version_and_malformed_signature() {
        let (endpoint, worker) = serve_kms_once(200, "application/json",
            br#"{"key_version":"kms-v2","signature_base64":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=="}"#.to_vec(), None);
        let provider =
            HttpKmsProvider::new(&endpoint, "kms-v1", "kms-token-not-for-logs-123".into()).unwrap();
        let binding = Fixture::new(44).binding("kms-v1", Purpose::SolanaMessage);
        assert_eq!(
            provider.sign(&binding, b"message"),
            Err(Refusal::InvalidBinding)
        );
        worker.join().unwrap();

        let (endpoint, worker) = serve_kms_once(
            200,
            "application/json",
            br#"{"key_version":"kms-v1","signature_base64":"not-base64"}"#.to_vec(),
            None,
        );
        let provider =
            HttpKmsProvider::new(&endpoint, "kms-v1", "kms-token-not-for-logs-123".into()).unwrap();
        assert_eq!(
            provider.sign(&binding, b"message"),
            Err(Refusal::InvalidSignature)
        );
        worker.join().unwrap();

        let body = serde_json::json!({
            "key_version": "kms-v1",
            "signature_base64": base64::engine::general_purpose::STANDARD.encode([0u8; 64]),
        })
        .to_string()
        .into_bytes();
        let (endpoint, worker) = serve_kms_once(200, "application/json", body, None);
        let signer = VerifiedSigner::new(
            binding,
            HttpKmsProvider::new(&endpoint, "kms-v1", "kms-token-not-for-logs-123".into()).unwrap(),
        );
        assert_eq!(
            signer.sign(Purpose::SolanaMessage, b"message"),
            Err(Refusal::InvalidSignature)
        );
        worker.join().unwrap();
    }

    #[test]
    fn kms_provider_refuses_duplicate_oversized_and_non_json_responses() {
        for (body, content_type) in [
            (br#"{"key_version":"kms-v1","key_version":"kms-v1","signature_base64":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=="}"#.to_vec(), "application/json"),
            (vec![b'x'; KMS_RESPONSE_LIMIT + 1], "application/json"),
            (b"{}".to_vec(), "text/plain"),
        ] {
            let (endpoint, worker) = serve_kms_once(200, content_type, body, None);
            let provider = HttpKmsProvider::new(&endpoint, "kms-v1", "kms-token-not-for-logs-123".into()).unwrap();
            let binding = Fixture::new(45).binding("kms-v1", Purpose::SolanaMessage);
            assert_eq!(provider.sign(&binding, b"message"), Err(Refusal::Unavailable));
            worker.join().unwrap();
        }
    }

    #[test]
    fn kms_provider_rejects_untrusted_urls_and_redacts_token() {
        for endpoint in [
            "http://example.com/sign",
            "https://user:password@example.com/sign",
            "https://kms.example.com/sign?token=secret",
            "https://kms.example.com/sign#fragment",
        ] {
            assert_eq!(
                HttpKmsProvider::new(endpoint, "kms-v1", "kms-token-not-for-logs-123".into()).err(),
                Some(Refusal::InvalidBinding)
            );
        }
        assert_eq!(
            HttpKmsProvider::new(
                "https://kms.example.com/sign",
                "bad/version",
                "kms-token-not-for-logs-123".into()
            )
            .err(),
            Some(Refusal::InvalidBinding)
        );
        assert_eq!(
            HttpKmsProvider::new("https://kms.example.com/sign", "kms-v1", "short".into()).err(),
            Some(Refusal::InvalidBinding)
        );
    }

    #[test]
    fn signs_exact_bytes_and_refuses_wrong_purpose_and_key() {
        let fixture = Fixture::new(7);
        let binding = fixture.binding("wallet-v1", Purpose::SolanaMessage);
        let wrong = Fixture::new(9);
        let signer = VerifiedSigner::new(binding.clone(), fixture);
        let message = b"synthetic Solana message bytes";
        let signature = signer.sign(Purpose::SolanaMessage, message).unwrap();
        assert!(binding.verify(message, &signature).is_ok());
        assert_eq!(
            binding.verify(b"changed", &signature),
            Err(Refusal::InvalidSignature)
        );
        assert_eq!(
            signer.sign(Purpose::BinanceSubscription, message),
            Err(Refusal::InvalidMessage)
        );
        assert_eq!(
            signer.sign(Purpose::SolanaMessage, &[]),
            Err(Refusal::InvalidMessage)
        );
        assert_eq!(
            signer.sign(Purpose::SolanaMessage, &[0; MAX_MESSAGE_BYTES + 1]),
            Err(Refusal::InvalidMessage)
        );
        assert_eq!(signer.provider.calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            VerifiedSigner::new(binding, wrong).sign(Purpose::SolanaMessage, message),
            Err(Refusal::InvalidSignature)
        );
    }

    #[test]
    fn rotation_requires_exact_prior_and_new_identity() {
        let first = Fixture::new(7);
        let second = Fixture::new(8);
        let old = first.binding("v1", Purpose::SolanaMessage);
        let next = second.binding("v2", Purpose::SolanaMessage);
        assert_eq!(old.rotate(&old, next.clone()).unwrap(), next);
        assert_eq!(
            old.rotate(&next, next.clone()),
            Err(Refusal::RotationConflict)
        );
        assert_eq!(
            old.rotate(&old, first.binding("v2", Purpose::SolanaMessage)),
            Err(Refusal::RotationConflict)
        );
        assert_eq!(
            old.rotate(&old, second.binding("v1", Purpose::SolanaMessage)),
            Err(Refusal::RotationConflict)
        );
        assert_eq!(
            old.rotate(&old, second.binding("v2", Purpose::BinanceSubscription)),
            Err(Refusal::RotationConflict)
        );
        assert!(!format!("{old:?}").contains("v1"));
        assert!(KeyBinding::new("bad/version".into(), [7; 32], Purpose::SolanaMessage).is_err());
    }

    #[test]
    fn audit_retains_only_fixed_purpose_and_outcome() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("custody.jsonl");
        let audit = std::sync::Arc::new(crate::AuditLog::open(&path).unwrap());
        let fixture = Fixture::new(3);
        let binding = fixture.binding("private-key-reference", Purpose::SolanaMessage);
        let signer = VerifiedSigner::new(binding, fixture).with_audit(audit);
        signer
            .sign(Purpose::SolanaMessage, b"private-transaction-payload")
            .unwrap();
        assert_eq!(
            signer.sign(Purpose::BinanceSubscription, b"private-transaction-payload"),
            Err(Refusal::InvalidMessage)
        );
        let contents = std::fs::read_to_string(path).unwrap();
        assert!(!contents.contains("private-key-reference"));
        assert!(!contents.contains("private-transaction-payload"));
        let rows: Vec<serde_json::Value> = contents
            .lines()
            .map(|row| serde_json::from_str(row).unwrap())
            .collect();
        assert_eq!(rows.len(), 3);
        assert_eq!(
            rows[0]["detail"],
            serde_json::json!({"purpose": 2, "outcome": "requested"})
        );
        assert_eq!(
            rows[1]["detail"],
            serde_json::json!({"purpose": 2, "outcome": "verified"})
        );
        assert_eq!(
            rows[2]["detail"],
            serde_json::json!({"purpose": 1, "outcome": "invalid_message"})
        );
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn broker_refuses_unsafe_endpoint_before_connecting() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        use std::os::unix::net::UnixListener;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("signer.sock");
        let alias = dir.path().join("alias.sock");
        let listener = UnixListener::bind(&path).unwrap();
        listener.set_nonblocking(true).unwrap();
        let uid = rustix::process::geteuid().as_raw();
        let binding = Fixture::new(4).binding("wallet-v1", Purpose::SolanaMessage);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o666)).unwrap();
        let broker = broker::LocalBroker::new(path.clone(), uid).unwrap();
        assert_eq!(broker.sign(&binding, b"message"), Err(Refusal::Unavailable));
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        symlink(&path, &alias).unwrap();
        let broker = broker::LocalBroker::new(alias.clone(), uid).unwrap();
        assert_eq!(broker.sign(&binding, b"message"), Err(Refusal::Unavailable));
        std::fs::remove_file(&alias).unwrap();
        std::fs::hard_link(&path, &alias).unwrap();
        let broker = broker::LocalBroker::new(path.clone(), uid).unwrap();
        assert_eq!(broker.sign(&binding, b"message"), Err(Refusal::Unavailable));
        std::fs::remove_file(&alias).unwrap();
        let broker = broker::LocalBroker::new(path, uid ^ 1).unwrap();
        assert_eq!(broker.sign(&binding, b"message"), Err(Refusal::Unavailable));
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn broker_protocol_and_refusal() {
        use std::io::{Read, Write};
        use std::os::unix::net::UnixListener;
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("signer.sock");
        let listener = UnixListener::bind(&path).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let fixture = Fixture::new(4);
        let binding = fixture.binding("wallet-v1", Purpose::SolanaMessage);
        let worker = std::thread::spawn(move || {
            for refuse in [false, true] {
                let (mut peer, _) = listener.accept().unwrap();
                peer.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
                let mut header = [0; 10];
                peer.read_exact(&mut header).unwrap();
                assert_eq!(&header[..4], b"AXS1");
                assert_eq!(header[4], Purpose::SolanaMessage.code());
                assert_eq!(header[5], 9);
                let size = u32::from_be_bytes(header[6..10].try_into().unwrap()) as usize;
                let mut payload = vec![0; size + 9];
                peer.read_exact(&mut payload).unwrap();
                assert_eq!(&payload[..9], b"wallet-v1");
                assert_eq!(&payload[9..], b"test-message");
                if refuse {
                    peer.write_all(&[1]).unwrap();
                } else {
                    peer.write_all(&[0]).unwrap();
                    peer.write_all(fixture.pair.sign(&payload[9..]).as_ref())
                        .unwrap();
                }
            }
        });
        let signer = VerifiedSigner::new(
            binding,
            broker::LocalBroker::new(path, rustix::process::geteuid().as_raw()).unwrap(),
        );
        assert!(signer.sign(Purpose::SolanaMessage, b"test-message").is_ok());
        assert_eq!(
            signer.sign(Purpose::SolanaMessage, b"test-message"),
            Err(Refusal::Unavailable)
        );
        worker.join().unwrap();
    }
}
