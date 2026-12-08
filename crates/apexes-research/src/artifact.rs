use std::collections::BTreeMap;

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
        let mut digest = Sha256::new();
        self.encoding()?.emit(|chunk| {
            digest.update(chunk);
            Ok(())
        })?;
        Ok(format!("{:x}", digest.finalize()))
    }

    /// Decode only bytes proven to use the exact historical canonical wire.
    /// All other representations go through the existing serde + canonical
    /// identity path. Raw SHA-256 is sound only after this proof.
    pub(crate) fn decode_canonical(wire: &[u8]) -> Option<Self> {
        if wire.len() > MAX_BYTES {
            return None;
        }
        let (header, content) = crate::byte_wire::split_tail(wire, b"\"content\":[", MAX_BYTES)?;
        let mut artifact: Self = serde_json::from_slice(&header).ok()?;
        if artifact.header().ok()? != header {
            return None;
        }
        artifact.content = content;
        artifact.validate().ok()?;
        Some(artifact)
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

    #[cfg(test)]
    pub(crate) fn encoded(&self) -> Result<Vec<u8>, ResearchError> {
        let encoding = self.encoding()?;
        let mut bytes = Vec::with_capacity(encoding.len);
        encoding.emit(|chunk| {
            bytes.extend_from_slice(chunk);
            Ok(())
        })?;
        Ok(bytes)
    }

    pub(crate) fn encoded_len(&self) -> Result<usize, ResearchError> {
        self.header()?
            .len()
            .checked_add(byte_array_interior_len(&self.content)?)
            .ok_or_else(|| invalid("encoded artifact size overflow"))
    }

    pub(crate) fn encoding(&self) -> Result<CanonicalEncoding<'_>, ResearchError> {
        let header = self.header()?;
        let len = header
            .len()
            .checked_add(byte_array_interior_len(&self.content)?)
            .ok_or_else(|| invalid("encoded artifact size overflow"))?;
        if len > MAX_BYTES {
            return Err(invalid("encoded artifact exceeds 64 MiB"));
        }
        // The skeleton must end with the empty content array and object end.
        // Fail closed if a future schema changes that field's position.
        if !header.ends_with(b"[]}") {
            return Err(invalid("unexpected artifact encoding skeleton"));
        }
        Ok(CanonicalEncoding {
            header,
            content: &self.content,
            len,
        })
    }

    fn header(&self) -> Result<Vec<u8>, ResearchError> {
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
        Ok(serde_json::to_vec(&Header {
            schema_version: self.schema_version,
            kind: self.kind,
            name: &self.name,
            revision: &self.revision,
            metadata: &self.metadata,
            content: &[],
        })?)
    }
}

// JSON numeric byte array, excluding the two brackets. Checked arithmetic
// makes the estimate usable for both the artifact and legacy result envelope.
pub(crate) fn byte_array_interior_len(bytes: &[u8]) -> Result<usize, ResearchError> {
    bytes
        .len()
        .checked_mul(4)
        .ok_or_else(|| invalid("byte array size overflow"))?;
    // Width counting has an independently checked upper bound. The sums
    // cannot overflow, even for a theoretical slice larger than a real artifact.
    let digits = bytes
        .iter()
        .map(|b| 1 + usize::from(*b >= 10) + usize::from(*b >= 100))
        .sum::<usize>();
    Ok(digits + bytes.len().saturating_sub(1))
}

const CHUNK: usize = 16 * 1024;

// Lookup each canonical decimal byte representation including its leading
// separator. Numeric JSON byte arrays retain precisely the same spelling as
// serde_json. The first element alone omits the comma.
#[derive(Clone, Copy)]
struct Digits {
    bytes: [u8; 4],
    len: usize,
}

const fn decimal_table() -> [Digits; 256] {
    let mut table = [Digits {
        bytes: [0; 4],
        len: 0,
    }; 256];
    let mut n = 0;
    while n < table.len() {
        let (bytes, len) = if n < 10 {
            ([b',', b'0' + n as u8, 0, 0], 2)
        } else if n < 100 {
            ([b',', b'0' + (n / 10) as u8, b'0' + (n % 10) as u8, 0], 3)
        } else {
            (
                [
                    b',',
                    b'0' + (n / 100) as u8,
                    b'0' + ((n / 10) % 10) as u8,
                    b'0' + (n % 10) as u8,
                ],
                4,
            )
        };
        table[n] = Digits { bytes, len };
        n += 1;
    }
    table
}

const DECIMAL: [Digits; 256] = decimal_table();

/// A bounded plan for the exact historical canonical bytes. No full encoded
/// array is retained by the plan. Both hashing and file publication use
/// this identical emission path.
pub(crate) struct CanonicalEncoding<'a> {
    header: Vec<u8>,
    content: &'a [u8],
    len: usize,
}

impl CanonicalEncoding<'_> {
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn emit(
        &self,
        mut sink: impl FnMut(&[u8]) -> Result<(), ResearchError>,
    ) -> Result<(), ResearchError> {
        let mut written = 0usize;
        let mut emit = |chunk: &[u8]| {
            written = written
                .checked_add(chunk.len())
                .filter(|&n| n <= self.len && n <= MAX_BYTES)
                .ok_or_else(|| invalid("encoded artifact exceeds selected size"))?;
            sink(chunk)
        };
        let prefix = self.header.len() - 2;
        emit(&self.header[..prefix])?;
        let mut buffer = [0u8; CHUNK];
        let mut used = 0;
        if let Some((&first, rest)) = self.content.split_first() {
            let first = DECIMAL[first as usize];
            buffer[..first.len - 1].copy_from_slice(&first.bytes[1..first.len]);
            used = first.len - 1;
            for &byte in rest {
                let digits = DECIMAL[byte as usize];
                if used + digits.len > CHUNK {
                    emit(&buffer[..used])?;
                    used = 0;
                }
                buffer[used..used + digits.len].copy_from_slice(&digits.bytes[..digits.len]);
                used += digits.len;
            }
        }
        if used > 0 {
            emit(&buffer[..used])?;
        }
        emit(b"]}")?;
        if written != self.len {
            return Err(invalid("encoded artifact size mismatch"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod streaming_tests {
    use super::*;

    fn fixture(kind: ArtifactKind, bytes: Vec<u8>) -> Artifact {
        Artifact::new(
            kind,
            "unicode-测试-quote-\"-slash-\\",
            "rev-1",
            BTreeMap::from([
                ("a-\\\"".into(), "value \"escaped\"".into()),
                ("é".into(), "한국어".into()),
            ]),
            bytes,
        )
        .unwrap()
    }

    #[test]
    fn every_byte_and_schema_kind_matches_independent_serde_encoding() {
        for kind in [
            ArtifactKind::Strategy,
            ArtifactKind::Dataset,
            ArtifactKind::Hypothesis,
            ArtifactKind::Configuration,
            ArtifactKind::Runtime,
            ArtifactKind::Result,
        ] {
            for bytes in [
                vec![0],
                vec![9, 10, 99, 100, 255],
                (0..=255).collect(),
                (0..=255).cycle().take(CHUNK * 3 + 7).collect(),
            ] {
                let artifact = fixture(kind, bytes);
                let expected = serde_json::to_vec(&artifact).unwrap();
                assert_eq!(artifact.encoded().unwrap(), expected);
                assert_eq!(artifact.encoded_len().unwrap(), expected.len());
                assert_eq!(
                    artifact.id().unwrap(),
                    format!("{:x}", Sha256::digest(&expected))
                );
                assert_eq!(
                    serde_json::from_slice::<Artifact>(&expected).unwrap(),
                    artifact
                );
            }
        }
    }

    #[test]
    fn canonical_fast_path_proves_exact_typed_header_and_payload() {
        let artifact = fixture(
            ArtifactKind::Dataset,
            (0..=255).cycle().take(32769).collect(),
        );
        let wire = serde_json::to_vec(&artifact).unwrap();
        assert_eq!(Artifact::decode_canonical(&wire), Some(artifact.clone()));
        let pretty = serde_json::to_vec_pretty(&artifact).unwrap();
        assert!(Artifact::decode_canonical(&pretty).is_none());
        let alternate = String::from_utf8(wire)
            .unwrap()
            .replace("测试", r"\u6d4b\u8bd5");
        assert!(Artifact::decode_canonical(alternate.as_bytes()).is_none());
        assert_eq!(
            serde_json::from_str::<Artifact>(&alternate).unwrap(),
            artifact
        );
    }

    #[test]
    fn chunk_boundaries_do_not_change_separators_or_size() {
        // Exercise all four possible final positions near the emission
        // boundary using one-, two- and three-digit decimal values.
        for byte in [0, 9, 10, 99, 100, 255] {
            for offset in -3isize..=3 {
                let width = if byte < 10 {
                    2
                } else if byte < 100 {
                    3
                } else {
                    4
                };
                let count = (CHUNK / width) as isize + offset;
                let artifact = fixture(ArtifactKind::Dataset, vec![byte; count as usize]);
                let plan = artifact.encoding().unwrap();
                let mut chunks = Vec::new();
                let mut actual = Vec::new();
                plan.emit(|chunk| {
                    chunks.push(chunk.len());
                    actual.extend_from_slice(chunk);
                    Ok(())
                })
                .unwrap();
                assert!(chunks.iter().all(|&len| len > 0 && len <= CHUNK));
                assert_eq!(chunks.iter().sum::<usize>(), plan.len());
                assert_eq!(actual, serde_json::to_vec(&artifact).unwrap());
            }
        }
    }

    #[test]
    fn arbitrary_mixed_bytes_and_large_metadata_preserve_wire_identity() {
        let mut state = 0x9e3779b97f4a7c15u64;
        let bytes = (0..500_003)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect();
        let mut artifact = fixture(ArtifactKind::Runtime, bytes);
        artifact.metadata = (0..128)
            .map(|i| (format!("key-{i:03}"), "\\\"é".repeat(800)))
            .collect();
        artifact.validate().unwrap();
        let expected = serde_json::to_vec(&artifact).unwrap();
        assert_eq!(artifact.encoded().unwrap(), expected);
        assert_eq!(
            artifact.id().unwrap(),
            format!("{:x}", Sha256::digest(expected))
        );
    }

    #[test]
    fn emit_stops_at_first_sink_failure_without_later_chunks() {
        let artifact = fixture(ArtifactKind::Dataset, vec![255; CHUNK * 3]);
        let encoding = artifact.encoding().unwrap();
        for fail_at in [1, 2, 3, 5] {
            let mut calls = 0;
            let result = encoding.emit(|_| {
                calls += 1;
                if calls == fail_at {
                    Err(invalid("test sink failure"))
                } else {
                    Ok(())
                }
            });
            assert!(
                matches!(result,Err(ResearchError::Invalid(message)) if message=="test sink failure")
            );
            assert_eq!(calls, fail_at);
        }
    }

    #[test]
    fn encoded_size_preflight_refuses_oversized_before_emission() {
        let artifact = fixture(ArtifactKind::Dataset, vec![255; MAX_BYTES / 4 + 1]);
        assert!(artifact.encoded_len().unwrap() > MAX_BYTES);
        assert!(artifact.encoding().is_err());
        assert!(artifact.id().is_err());
        assert!(artifact.encoded().is_err());
    }

    #[test]
    #[ignore = "explicit 64 MiB boundary qualification"]
    fn exact_encoded_limit_is_admitted_and_one_byte_more_refused() {
        let mut artifact = fixture(ArtifactKind::Dataset, vec![255]);
        let empty = artifact.header().unwrap().len();
        let interior = MAX_BYTES - empty;
        // All 255s contribute four bytes each, minus one for the first
        // comma. Add a shorter decimal representation for the remainder.
        let quotient = (interior + 1) / 4;
        let remainder = (interior + 1) % 4;
        artifact.content = vec![255; quotient];
        match remainder {
            0 => {}
            1 => {
                artifact.content[0] = 99;
                artifact.content.push(9);
            }
            2 => artifact.content.push(9),
            3 => artifact.content.push(99),
            _ => unreachable!(),
        }
        assert_eq!(artifact.encoded_len().unwrap(), MAX_BYTES);
        let encoding = artifact.encoding().unwrap();
        let mut bytes = 0;
        encoding
            .emit(|chunk| {
                bytes += chunk.len();
                Ok(())
            })
            .unwrap();
        assert_eq!(bytes, MAX_BYTES);
        artifact.content.push(0);
        assert!(artifact.encoding().is_err());
    }
}
