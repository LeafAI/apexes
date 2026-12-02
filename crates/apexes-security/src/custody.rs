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
