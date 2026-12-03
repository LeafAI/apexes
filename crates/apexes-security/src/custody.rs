//! Explicit Ed25519 custody binding. No private key enters this client.
//! Provider authorization and hardware attestation are external concerns.

use ring::signature::{ED25519, UnparsedPublicKey};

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
