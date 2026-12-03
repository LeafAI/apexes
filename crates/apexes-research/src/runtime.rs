//! Immutable, content-addressed identity for the executable research runtime.
use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::Read;
use std::path::Path;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{Artifact, ArtifactKind, ResearchError, invalid, validate_text};

const MAX_FEATURES: usize = 256;
const MAX_RUNTIME_FILE_BYTES: u64 = 1024 * 1024 * 1024;

/// Digests and build coordinates which an executor must attest before a
/// version-2 experiment is run or replayed. The executable and dependency
/// lock bytes are hashed by the constructor and are not embedded in the store.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeManifest {
    schema_version: u32,
    executable_sha256: String,
    dependency_lock_sha256: String,
    toolchain: String,
    target: String,
    features: Vec<String>,
}

impl RuntimeManifest {
    /// Hash the actual executor and lockfile paths without embedding either
    /// file in the artifact or allocating a second full-size copy in memory.
    pub fn from_files(
        executable: impl AsRef<Path>,
        dependency_lock: impl AsRef<Path>,
        toolchain: &str,
        target: &str,
        features: &[String],
    ) -> Result<Self, ResearchError> {
        let executable_sha256 = digest_file(executable.as_ref(), "read executor binary")?;
        let dependency_lock_sha256 =
            digest_file(dependency_lock.as_ref(), "read dependency lockfile")?;
        Self::from_digests(
            executable_sha256,
            dependency_lock_sha256,
            toolchain,
            target,
            features,
        )
    }

    pub fn from_bytes(
        executable: &[u8],
        dependency_lock: &[u8],
        toolchain: &str,
        target: &str,
        features: &[String],
    ) -> Result<Self, ResearchError> {
        if executable.is_empty()
            || dependency_lock.is_empty()
            || executable.len() > crate::artifact::MAX_BYTES
            || dependency_lock.len() > crate::artifact::MAX_BYTES
        {
            return Err(invalid(
                "executor and dependency-lock inputs must be nonempty and bounded to 64 MiB",
            ));
        }
        Self::from_digests(
            digest(executable),
            digest(dependency_lock),
            toolchain,
            target,
            features,
        )
    }

    fn from_digests(
        executable_sha256: String,
        dependency_lock_sha256: String,
        toolchain: &str,
        target: &str,
        features: &[String],
    ) -> Result<Self, ResearchError> {
        let mut normalized = BTreeSet::new();
        if features.len() > MAX_FEATURES {
            return Err(invalid("runtime feature list exceeds 256 entries"));
        }
        for feature in features {
            validate_text(feature, 256)?;
            if !normalized.insert(feature.clone()) {
                return Err(invalid("runtime feature list contains a duplicate"));
            }
        }
        let manifest = Self {
            schema_version: 1,
            executable_sha256,
            dependency_lock_sha256,
            toolchain: toolchain.to_owned(),
            target: target.to_owned(),
            features: normalized.into_iter().collect(),
        };
        manifest.validate()?;
        Ok(manifest)
    }

    pub fn executable_sha256(&self) -> &str {
        &self.executable_sha256
    }

    pub fn dependency_lock_sha256(&self) -> &str {
        &self.dependency_lock_sha256
    }

    pub fn toolchain(&self) -> &str {
        &self.toolchain
    }

    pub fn target(&self) -> &str {
        &self.target
    }

    pub fn features(&self) -> &[String] {
        &self.features
    }

    /// Store the manifest as a typed immutable artifact. Its artifact identity
    /// includes every digest, toolchain/target coordinate and enabled feature.
    pub fn to_artifact(&self) -> Result<Artifact, ResearchError> {
        self.validate()?;
        Artifact::new(
            ArtifactKind::Runtime,
            "executor-runtime",
            "1",
            Default::default(),
            serde_json::to_vec(self)?,
        )
    }

    pub fn from_artifact(artifact: &Artifact) -> Result<Self, ResearchError> {
        if artifact.kind() != ArtifactKind::Runtime {
            return Err(ResearchError::WrongKind {
                expected: ArtifactKind::Runtime,
                actual: artifact.kind(),
            });
        }
        let manifest: Self = serde_json::from_slice(artifact.content())?;
        manifest.validate()?;
        Ok(manifest)
    }

    fn validate(&self) -> Result<(), ResearchError> {
        if self.schema_version != 1
            || !valid_digest(&self.executable_sha256)
            || !valid_digest(&self.dependency_lock_sha256)
            || self.features.len() > MAX_FEATURES
            || self.features.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(invalid("runtime manifest is malformed or noncanonical"));
        }
        validate_text(&self.toolchain, 256)?;
        validate_text(&self.target, 256)?;
        for feature in &self.features {
            validate_text(feature, 256)?;
        }
        Ok(())
    }
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn digest_file(path: &Path, operation: &'static str) -> Result<String, ResearchError> {
    let metadata =
        fs::symlink_metadata(path).map_err(|source| ResearchError::Io { operation, source })?;
    if !metadata.is_file() || metadata.len() == 0 || metadata.len() > MAX_RUNTIME_FILE_BYTES {
        return Err(invalid(
            "runtime identity files must be regular, nonempty and no larger than 1 GiB",
        ));
    }
    let mut file = File::open(path).map_err(|source| ResearchError::Io { operation, source })?;
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    let mut total = 0_u64;
    loop {
        let count = file
            .read(&mut buffer)
            .map_err(|source| ResearchError::Io { operation, source })?;
        if count == 0 {
            break;
        }
        total = total.saturating_add(count as u64);
        if total > MAX_RUNTIME_FILE_BYTES {
            return Err(invalid("runtime identity file grew beyond the 1 GiB limit"));
        }
        hasher.update(&buffer[..count]);
    }
    if total == 0 {
        return Err(invalid("runtime identity file became empty while hashing"));
    }
    Ok(format!("{:x}", hasher.finalize()))
}

fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}
