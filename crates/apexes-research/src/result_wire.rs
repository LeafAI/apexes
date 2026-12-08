//! Compact result wire encoding, with byte-identical legacy publication
//! whenever the original nested JSON representation fits.
use std::collections::BTreeMap;

use crate::artifact::{MAX_BYTES, byte_array_interior_len};
use crate::{Artifact, ArtifactKind, Experiment, ExperimentReceipt, ResearchError, invalid};

const NAME: &str = "experiment-result";
const MAGIC: &[u8; 8] = b"APXRSLT2";
const HEADER: usize = MAGIC.len() + 4 + 8;
const MAX_MANIFEST: usize = 32 * 1024;

fn artifact(revision: &str, content: Vec<u8>) -> Result<Artifact, ResearchError> {
    Artifact::new(
        ArtifactKind::Result,
        NAME,
        revision,
        BTreeMap::new(),
        content,
    )
}

/// Exact encoded size of the legacy artifact without generating the nested
/// numeric arrays. The interior of the legacy output array consists solely
/// of ASCII digits and commas; each adds two decimal digits and one separator
/// to the outer artifact's content array. Everything else is unchanged.
fn legacy_size(experiment: &Experiment, output: &[u8]) -> Result<usize, ResearchError> {
    let empty = ExperimentReceipt {
        experiment: experiment.clone(),
        output: Vec::new(),
    };
    let skeleton = artifact("1", serde_json::to_vec(&empty)?)?;
    let interior = byte_array_interior_len(output)?;
    skeleton
        .encoded_len()?
        .checked_add(
            interior
                .checked_mul(3)
                .ok_or_else(|| invalid("legacy result size overflow"))?,
        )
        .ok_or_else(|| invalid("legacy result size overflow"))
}

pub(crate) fn encode(experiment: &Experiment, output: Vec<u8>) -> Result<Artifact, ResearchError> {
    experiment.validate()?;
    if output.is_empty() || output.len() > MAX_BYTES {
        return Err(invalid("experiment output must be nonempty and bounded"));
    }
    if legacy_size(experiment, &output)? <= MAX_BYTES {
        return artifact(
            "1",
            serde_json::to_vec(&ExperimentReceipt {
                experiment: experiment.clone(),
                output,
            })?,
        );
    }
    compact(experiment, &output)
}

fn compact(experiment: &Experiment, output: &[u8]) -> Result<Artifact, ResearchError> {
    let manifest = serde_json::to_vec(experiment)?;
    if manifest.is_empty() || manifest.len() > MAX_MANIFEST {
        return Err(invalid("compact result manifest exceeds capacity"));
    }
    let length = HEADER
        .checked_add(manifest.len())
        .and_then(|n| n.checked_add(output.len()))
        .filter(|n| *n <= MAX_BYTES)
        .ok_or_else(|| invalid("compact result exceeds capacity"))?;
    let mut content = Vec::with_capacity(length);
    content.extend_from_slice(MAGIC);
    content.extend_from_slice(&(manifest.len() as u32).to_be_bytes());
    content.extend_from_slice(&(output.len() as u64).to_be_bytes());
    content.extend_from_slice(&manifest);
    content.extend_from_slice(output);
    let result = artifact("2", content)?;
    if result.encoded_len()? > MAX_BYTES {
        return Err(invalid("encoded compact result exceeds 64 MiB"));
    }
    Ok(result)
}

pub(crate) fn decode(artifact: &Artifact) -> Result<ExperimentReceipt, ResearchError> {
    if artifact.kind() != ArtifactKind::Result {
        return Err(ResearchError::WrongKind {
            expected: ArtifactKind::Result,
            actual: artifact.kind(),
        });
    }
    let receipt = match artifact.revision() {
        // Retain legacy decoder behavior for historical revision-1 artifacts.
        "1" => match decode_canonical_legacy(artifact.content()) {
            Some(receipt) => receipt,
            None => serde_json::from_slice(artifact.content())?,
        },
        "2" if artifact.name() == NAME && artifact.metadata().is_empty() => {
            decode_compact(artifact.content())?
        }
        _ => return Err(invalid("unsupported result receipt revision")),
    };
    if receipt.output.is_empty() || receipt.output.len() > MAX_BYTES {
        return Err(invalid("experiment output must be nonempty and bounded"));
    }
    receipt.experiment.validate()?;
    Ok(receipt)
}

// Keep the revision-1 compatibility path for reordered fields, whitespace,
// and any other historically accepted serde representation. The fast path
// is used only for an exact typed canonical skeleton and strict byte grammar.
fn decode_canonical_legacy(wire: &[u8]) -> Option<ExperimentReceipt> {
    if wire.len() > MAX_BYTES {
        return None;
    }
    let (header, output) = crate::byte_wire::split_tail(wire, b"\"output\":[", MAX_BYTES)?;
    let mut receipt: ExperimentReceipt = serde_json::from_slice(&header).ok()?;
    if serde_json::to_vec(&receipt).ok()? != header {
        return None;
    }
    receipt.output = output;
    Some(receipt)
}

fn decode_compact(content: &[u8]) -> Result<ExperimentReceipt, ResearchError> {
    if content.len() < HEADER || content.len() > MAX_BYTES || !content.starts_with(MAGIC) {
        return Err(invalid("invalid compact result header"));
    }
    let manifest_len =
        u32::from_be_bytes(content[8..12].try_into().expect("fixed header")) as usize;
    let output_len = usize::try_from(u64::from_be_bytes(
        content[12..20].try_into().expect("fixed header"),
    ))
    .map_err(|_| invalid("compact result length overflow"))?;
    if manifest_len == 0 || manifest_len > MAX_MANIFEST || output_len == 0 {
        return Err(invalid("invalid compact result lengths"));
    }
    let end = HEADER
        .checked_add(manifest_len)
        .ok_or_else(|| invalid("compact result length overflow"))?;
    if end.checked_add(output_len) != Some(content.len()) {
        return Err(invalid("compact result length mismatch"));
    }
    let manifest = &content[HEADER..end];
    let experiment: Experiment = serde_json::from_slice(manifest)?;
    experiment.validate()?;
    if serde_json::to_vec(&experiment)? != manifest {
        return Err(invalid("noncanonical compact result manifest"));
    }
    Ok(ExperimentReceipt {
        experiment,
        output: content[end..].to_vec(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn experiment() -> Experiment {
        Experiment::new(
            "a".repeat(64),
            "b".repeat(64),
            "c".repeat(64),
            "d".repeat(64),
            "runtime-\\\"-测试",
            42,
        )
        .unwrap()
    }

    #[test]
    fn legacy_estimate_matches_exact_encoding_and_retains_id() {
        let experiment = experiment();
        for output in [
            vec![0],
            vec![9, 10, 99, 100, 255],
            (0..=255).collect(),
            b"result bytes".repeat(100),
        ] {
            let old = artifact(
                "1",
                serde_json::to_vec(&ExperimentReceipt {
                    experiment: experiment.clone(),
                    output: output.clone(),
                })
                .unwrap(),
            )
            .unwrap();
            assert_eq!(
                old.encoded().unwrap().len(),
                legacy_size(&experiment, &output).unwrap()
            );
            assert_eq!(old.encoded_len().unwrap(), old.encoded().unwrap().len());
            let actual = encode(&experiment, output.clone()).unwrap();
            assert_eq!(actual.id().unwrap(), old.id().unwrap());
            assert_eq!(decode(&actual).unwrap().output, output);
        }
    }

    #[test]
    fn legacy_fast_path_is_used_only_for_exact_typed_wire() {
        let receipt = ExperimentReceipt {
            experiment: experiment(),
            output: (0..=255).cycle().take(32769).collect(),
        };
        let wire = serde_json::to_vec(&receipt).unwrap();
        assert_eq!(decode_canonical_legacy(&wire), Some(receipt.clone()));
        let pretty = serde_json::to_vec_pretty(&receipt).unwrap();
        assert!(decode_canonical_legacy(&pretty).is_none());
        assert_eq!(
            serde_json::from_slice::<ExperimentReceipt>(&pretty).unwrap(),
            receipt
        );
    }

    #[test]
    fn compact_arbitrary_bytes_round_trip_and_exact_header() {
        let experiment = experiment();
        let output: Vec<u8> = (0..=255).collect();
        let artifact = compact(&experiment, &output).unwrap();
        assert_eq!(artifact.revision(), "2");
        let decoded = decode(&artifact).unwrap();
        assert_eq!(decoded.experiment, experiment);
        assert_eq!(decoded.output, output);
        assert_eq!(
            artifact.encoded_len().unwrap(),
            artifact.encoded().unwrap().len()
        );
        let manifest = serde_json::to_vec(&experiment).unwrap();
        assert_eq!(&artifact.content()[..8], MAGIC);
        assert_eq!(
            &artifact.content()[8..12],
            &(manifest.len() as u32).to_be_bytes()
        );
        assert_eq!(
            &artifact.content()[12..20],
            &(output.len() as u64).to_be_bytes()
        );
        assert_eq!(
            &artifact.content()[HEADER..HEADER + manifest.len()],
            &manifest
        );
    }

    #[test]
    fn malformed_compact_envelope_is_refused() {
        let good = compact(&experiment(), b"output").unwrap();
        let content = good.content();
        let variants = [
            {
                let mut v = content.to_vec();
                v[0] ^= 1;
                v
            },
            content[..19].to_vec(),
            {
                let mut v = content.to_vec();
                v[8..12].copy_from_slice(&0u32.to_be_bytes());
                v
            },
            {
                let mut v = content.to_vec();
                v[8..12].copy_from_slice(&u32::MAX.to_be_bytes());
                v
            },
            {
                let mut v = content.to_vec();
                v[12..20].copy_from_slice(&0u64.to_be_bytes());
                v
            },
            {
                let mut v = content.to_vec();
                v[12..20].copy_from_slice(&u64::MAX.to_be_bytes());
                v
            },
            content[..content.len() - 1].to_vec(),
            {
                let mut v = content.to_vec();
                v.push(0);
                v
            },
        ];
        for bad in variants {
            assert!(decode(&artifact("2", bad).unwrap()).is_err());
        }
        let mut noncanonical = content.to_vec();
        noncanonical.insert(HEADER, b' ');
        let len = u32::from_be_bytes(content[8..12].try_into().unwrap()) + 1;
        noncanonical[8..12].copy_from_slice(&len.to_be_bytes());
        assert!(decode(&artifact("2", noncanonical).unwrap()).is_err());
        for revision in ["1", "3"] {
            assert!(decode(&artifact(revision, content.to_vec()).unwrap()).is_err());
        }
        let wrong_name = Artifact::new(
            ArtifactKind::Result,
            "other",
            "2",
            BTreeMap::new(),
            content.to_vec(),
        )
        .unwrap();
        assert!(decode(&wrong_name).is_err());
        let wrong_metadata = Artifact::new(
            ArtifactKind::Result,
            NAME,
            "2",
            BTreeMap::from([("a".into(), "b".into())]),
            content.to_vec(),
        )
        .unwrap();
        assert!(decode(&wrong_metadata).is_err());
    }
}
