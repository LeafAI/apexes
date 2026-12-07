use std::collections::BTreeMap;
use std::io::{self, Write};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{ResearchError, invalid, validate_text};

pub(crate) const MAX_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactKind {
    Strategy,
    Dataset,
    Hypothesis,
    Configuration,
    Runtime,
    Result,
}

/// Identity covers schema, kind, logical name, revision, metadata and exact bytes.
/// Fields are private so validation cannot be bypassed by direct construction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Artifact {
    schema_version: u32,
    kind: ArtifactKind,
    name: String,
    revision: String,
    metadata: BTreeMap<String, String>,
    content: Vec<u8>,
}

impl Artifact {
    pub fn new(
        kind: ArtifactKind,
        name: &str,
        revision: &str,
        metadata: BTreeMap<String, String>,
        content: Vec<u8>,
    ) -> Result<Self, ResearchError> {
        let artifact = Self {
            schema_version: 1,
            kind,
            name: name.to_owned(),
            revision: revision.to_owned(),
            metadata,
            content,
        };
        artifact.validate()?;
        Ok(artifact)
    }

    pub fn id(&self) -> Result<String, ResearchError> {
        self.validate()?;
        Ok(format!("{:x}", Sha256::digest(self.encoded()?)))
    }

    pub fn kind(&self) -> ArtifactKind {
        self.kind
    }

    pub fn content(&self) -> &[u8] {
        &self.content
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn revision(&self) -> &str {
        &self.revision
    }

    pub fn metadata(&self) -> &BTreeMap<String, String> {
        &self.metadata
    }

    pub(crate) fn validate(&self) -> Result<(), ResearchError> {
        if self.schema_version != 1 {
            return Err(invalid("unsupported artifact schema version"));
        }
        validate_text(&self.name, 256)?;
        validate_text(&self.revision, 256)?;
        if self.content.is_empty() || self.content.len() > MAX_BYTES || self.metadata.len() > 128 {
            return Err(invalid(
                "content must be nonempty and bounded; at most 128 metadata entries",
            ));
        }
        for (key, value) in &self.metadata {
            validate_text(key, 256)?;
            validate_text(value, 4096)?;
        }
        Ok(())
    }

    pub(crate) fn encoded(&self) -> Result<Vec<u8>, ResearchError> {
        // Check the encoded size before allocating the serialization. In
        // JSON a byte is represented by one to three decimal digits, plus
        // separators, so raw content length alone is not an adequate bound.
        let bytes = self.encoded_len()?;
        if bytes > MAX_BYTES {
            return Err(invalid("encoded artifact exceeds 64 MiB"));
        }
        let mut writer = BoundedArtifact {
            bytes: Vec::with_capacity(bytes),
            exceeded: false,
        };
        match serde_json::to_writer(&mut writer, self) {
            Ok(()) => Ok(writer.bytes),
            Err(_) if writer.exceeded => Err(invalid("encoded artifact exceeds 64 MiB")),
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) fn encoded_len(&self) -> Result<usize, ResearchError> {
        // Keep the skeleton field order and representation identical to the
        // derived wire encoding, without cloning the large byte content.
        #[derive(Serialize)]
        struct Header<'a> {
            schema_version: u32,
            kind: ArtifactKind,
            name: &'a str,
            revision: &'a str,
            metadata: &'a BTreeMap<String, String>,
            content: &'a [u8],
        }
        let header = serde_json::to_vec(&Header {
            schema_version: self.schema_version,
            kind: self.kind,
            name: &self.name,
            revision: &self.revision,
            metadata: &self.metadata,
            content: &[],
        })?;
        header
            .len()
            .checked_add(byte_array_interior_len(&self.content)?)
            .ok_or_else(|| invalid("encoded artifact size overflow"))
    }
}

// JSON numeric byte array, excluding the two brackets. Checked arithmetic
// makes the estimate usable for both the artifact and legacy result envelope.
pub(crate) fn byte_array_interior_len(bytes: &[u8]) -> Result<usize, ResearchError> {
    let digits = bytes
        .iter()
        .try_fold(0usize, |sum, byte| {
            sum.checked_add(if *byte < 10 {
                1
            } else if *byte < 100 {
                2
            } else {
                3
            })
        })
        .ok_or_else(|| invalid("byte array size overflow"))?;
    digits
        .checked_add(bytes.len().saturating_sub(1))
        .ok_or_else(|| invalid("byte array size overflow"))
}

struct BoundedArtifact {
    bytes: Vec<u8>,
    exceeded: bool,
}

impl Write for BoundedArtifact {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_BYTES.saturating_sub(self.bytes.len()) {
            self.exceeded = true;
            return Err(io::Error::other("encoded artifact exceeds capacity"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
