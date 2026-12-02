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
        f.debug_struct("KeyBinding").field("purpose", &self.purpose).finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    InvalidBinding,
    InvalidMessage,
    Unavailable,
    InvalidSignature,
    RotationConflict,
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidBinding => "invalid custody binding",
            Self::InvalidMessage => "invalid signing message",
            Self::Unavailable => "custody unavailable or refused",
            Self::InvalidSignature => "custody signature verification failed",
            Self::RotationConflict => "custody rotation refused",
        })
    }
}

impl std::error::Error for Refusal {}

impl KeyBinding {
    pub fn new(version: String, public_key: [u8; 32], purpose: Purpose) -> Result<Self, Refusal> {
        if version.is_empty() || version.len() > 64 || !version.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')
        }) || public_key == [0; 32] {
            return Err(Refusal::InvalidBinding);
        }
        Ok(Self { version, public_key, purpose })
    }

    pub fn version(&self) -> &str {
        &self.version
    }

    pub fn purpose(&self) -> Purpose {
        self.purpose
    }

    /// Verify the exact message, not a hash or a signature over a broker envelope.
    pub fn verify(&self, message: &[u8], signature: &[u8; 64]) -> Result<(), Refusal> {
        UnparsedPublicKey::new(&ED25519, self.public_key)
            .verify(message, signature).map_err(|_| Refusal::InvalidSignature)
    }

    /// Prepare a new immutable binding. An independently verified old binding
    /// must match; rotation never mutates an in-flight signer.
    pub fn rotate(&self, expected: &Self, next: Self) -> Result<Self, Refusal> {
        if self != expected || next.version == self.version || next.public_key == self.public_key
            || next.purpose != self.purpose {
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
}

impl<P: Provider> VerifiedSigner<P> {
    pub fn new(binding: KeyBinding, provider: P) -> Self {
        Self { binding, provider }
    }

    pub fn binding(&self) -> &KeyBinding {
        &self.binding
    }

    pub fn sign(&self, purpose: Purpose, message: &[u8]) -> Result<[u8; 64], Refusal> {
        if purpose != self.binding.purpose || message.is_empty() || message.len() > MAX_MESSAGE_BYTES {
            return Err(Refusal::InvalidMessage);
        }
        let signature = self.provider.sign(&self.binding, message)?;
        self.binding.verify(message, &signature)?;
        Ok(signature)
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
    use std::os::unix::net::UnixStream;
    use std::path::PathBuf;
    use std::time::{Duration, Instant};

    const TIMEOUT: Duration = Duration::from_secs(2);

    pub struct LocalBroker {
        socket: PathBuf,
    }

    impl LocalBroker {
        pub fn new(socket: PathBuf) -> Result<Self, Refusal> {
            if !socket.is_absolute() {
                return Err(Refusal::InvalidBinding);
            }
            SockAddr::unix(&socket).map_err(|_| Refusal::InvalidBinding)?;
            Ok(Self { socket })
        }
    }

    fn remaining(deadline: Instant) -> Result<Duration, Refusal> {
        deadline.checked_duration_since(Instant::now())
            .filter(|duration| !duration.is_zero()).ok_or(Refusal::Unavailable)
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
            let socket = Socket::new(Domain::UNIX, Type::STREAM, None)
                .map_err(|_| Refusal::Unavailable)?;
            socket.connect_timeout(
                &SockAddr::unix(&self.socket).map_err(|_| Refusal::Unavailable)?,
                remaining(deadline)?,
            ).map_err(|_| Refusal::Unavailable)?;
            let mut stream: UnixStream = socket.into();
            let mut sent = 0;
            while sent < request.len() {
                stream.set_write_timeout(Some(remaining(deadline)?)).map_err(|_| Refusal::Unavailable)?;
                let n = stream.write(&request[sent..]).map_err(|_| Refusal::Unavailable)?;
                if n == 0 { return Err(Refusal::Unavailable); }
                sent += n;
            }
            let mut response = [0u8; 65];
            let mut read = 0;
            while read < response.len() {
                stream.set_read_timeout(Some(remaining(deadline)?)).map_err(|_| Refusal::Unavailable)?;
                let n = stream.read(&mut response[read..]).map_err(|_| Refusal::Unavailable)?;
                if n == 0 || response[0] != 0 { return Err(Refusal::Unavailable); }
                read += n;
            }
            remaining(deadline)?;
            let mut signature = [0; 64];
            signature.copy_from_slice(&response[1..]);
            Ok(signature)
        }
    }
}
