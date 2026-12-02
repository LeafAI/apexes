//! Bounded local evidence input. The final path component must be a regular
//! file; parent directories remain trusted. Independent receipt verification
//! is required after reading. This is not a filesystem sandbox.
use std::fs::File;
use std::io::{self, Read};
use std::path::Path;

/// Open without following the final symlink or waiting for a FIFO writer.
/// Inspect the opened descriptor, not a prior pathname lookup.
pub fn read_bounded_regular(path: &Path, limit: usize) -> io::Result<Vec<u8>> {
    use rustix::fs::{Mode, OFlags};
    let fd = rustix::fs::open(
        path,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )?;
    read_opened_regular(File::from(fd), limit)
}

fn read_opened_regular(input: File, limit: usize) -> io::Result<Vec<u8>> {
    let max = u64::try_from(limit).map_err(io::Error::other)?;
    let cap = max
        .checked_add(1)
        .ok_or_else(|| io::Error::other("invalid evidence input capacity"))?;
    let metadata = input.metadata()?;
    if !metadata.is_file() || metadata.len() > max {
        return Err(io::Error::other(
            "evidence input must be a bounded regular file",
        ));
    }
    let mut bytes = Vec::new();
    input.take(cap).read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(io::Error::other("evidence input exceeds capacity"));
    }
    Ok(bytes)
}

/// Read and validate the independently chosen market scope before opening
/// a potentially large capture. Both timing evidence formats use this scope.
pub fn read_observation_scope(path: &Path) -> io::Result<Vec<(apexes_core::Venue, String)>> {
    let scope: Vec<(apexes_core::Venue, String)> =
        serde_json::from_slice(&read_bounded_regular(path, 128 * 1024)?)
            .map_err(io::Error::other)?;
    if scope.is_empty()
        || scope.len() > 128
        || scope.iter().any(|(_, symbol)| {
            symbol.is_empty() || symbol.len() > 128 || symbol.chars().any(char::is_control)
        })
        || scope.iter().collect::<std::collections::HashSet<_>>().len() != scope.len()
    {
        return Err(io::Error::other("invalid selected observation scope"));
    }
    Ok(scope)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn scope_preflight_rejects_empty_duplicate_control_and_oversize_symbols() {
        use apexes_core::Venue;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("scope.json");
        let valid = vec![(Venue::Binance, "BTCUSDT".to_owned())];
        std::fs::write(&path, serde_json::to_vec(&valid).unwrap()).unwrap();
        assert_eq!(read_observation_scope(&path).unwrap(), valid);
        for invalid in [
            vec![],
            vec![valid[0].clone(), valid[0].clone()],
            vec![(Venue::Binance, "".into())],
            vec![(Venue::Binance, "BTC\nUSDT".into())],
            vec![(Venue::Binance, "x".repeat(129))],
            (0..129)
                .map(|i| (Venue::Binance, format!("S{i}")))
                .collect(),
        ] {
            std::fs::write(&path, serde_json::to_vec(&invalid).unwrap()).unwrap();
            assert!(read_observation_scope(&path).is_err());
        }
    }

    #[test]
    fn opened_evidence_is_bound_to_descriptor_not_replaced_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("evidence.json");
        let old_path = dir.path().join("old.json");
        std::fs::write(&path, b"old").unwrap();
        let input = std::fs::File::open(&path).unwrap();
        std::fs::rename(&path, &old_path).unwrap();
        std::fs::write(&path, b"new").unwrap();
        assert_eq!(read_opened_regular(input, 3).unwrap(), b"old");
        let input = std::fs::File::open(&old_path).unwrap();
        std::fs::write(&old_path, b"oversized").unwrap();
        assert!(read_opened_regular(input, 3).is_err());
    }
}
