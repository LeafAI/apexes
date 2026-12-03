//! Explicit local evidence output for a single-use coherent stop. No startup authority.
use crate::{EngineError, LaunchConfig, SessionMode};
use apexes_oms::CoherentCheckpointReceipt;
use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
};

pub(crate) struct StopTimingOutput {
    directory: PathBuf,
}

impl StopTimingOutput {
    /// Fail before strategy loading, credential resolution or control binding.
    /// Preflight does not reserve filenames: create-new is enforced at stop.
    pub(crate) fn prepare(
        config: &LaunchConfig,
        receipt_selected: bool,
        directory: Option<&Path>,
    ) -> io::Result<Option<Self>> {
        let Some(directory) = directory else {
            return Ok(None);
        };
        if !receipt_selected
            || !matches!(config.mode, SessionMode::Live { .. })
            || config.live_observation
                != Some(apexes_backtest::clock::LiveObservationPolicy::ConsumerUtc)
        {
            return Err(io::Error::other(
                "stop timing requires explicit live recovery and consumer_utc",
            ));
        }
        let directory = fs::canonicalize(directory)?;
        if !directory.is_dir() {
            return Err(io::Error::other(
                "stop timing output must be an existing directory",
            ));
        }
        let output = Self { directory };
        for path in [output.boundary_path(), output.timing_path()] {
            match fs::symlink_metadata(path) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                Err(error) => return Err(error),
                Ok(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "stop timing output already exists",
                    ));
                }
            }
        }
        Ok(Some(output))
    }

    fn boundary_path(&self) -> PathBuf {
        self.directory.join("boundary.json")
    }
    pub(crate) fn timing_path(&self) -> PathBuf {
        self.directory.join("timing.json")
    }

    fn write_boundary(&self, receipt: &CoherentCheckpointReceipt) -> io::Result<()> {
        let bytes = serde_json::to_vec(receipt).map_err(io::Error::other)?;
        if bytes.len() > 16384 {
            return Err(io::Error::other("boundary receipt exceeds size limit"));
        }
        let directory = fs::File::open(&self.directory)?;
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(self.boundary_path())?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        directory.sync_all()
    }

    /// Called only after the runtime returns an acknowledged checkpoint. Try
    /// retaining the boundary even if timing failed; report both outcomes.
    pub(crate) fn finish(
        &self,
        boundary: &CoherentCheckpointReceipt,
        timing: io::Result<()>,
    ) -> Result<(), EngineError> {
        let boundary = self.write_boundary(boundary);
        if boundary.is_err() || timing.is_err() {
            let status = |result: io::Result<()>| match result {
                Ok(()) => "retained".to_owned(),
                Err(error) => format!("not acknowledged ({error})"),
            };
            return Err(EngineError::StopTimingRetention {
                boundary: status(boundary),
                timing: status(timing),
            });
        }
        tracing::info!("coherent stop checkpoint acknowledged; local boundary and timing retained");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_strategy::checkpoint::{CheckpointReceipt, StateCursor, StateIdentity};

    #[test]
    fn acknowledged_boundary_retained_even_when_timing_fails_and_never_overwritten() {
        let directory =
            std::env::temp_dir().join(format!("apexes-stop-boundary-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&directory).unwrap();
        let output = StopTimingOutput {
            directory: directory.clone(),
        };
        let mut receipt = CoherentCheckpointReceipt {
            version: 1,
            checkpoint: CheckpointReceipt {
                identity: StateIdentity {
                    strategy: "fixture".into(),
                    revision: "1".into(),
                    config_sha256: "a".repeat(64),
                    scope: "fixture".into(),
                    payload_version: 1,
                },
                cursor: StateCursor {
                    ordinal: 2,
                    observed_at: chrono::DateTime::from_timestamp(2, 0).unwrap(),
                },
                envelope_sha256: "b".repeat(64),
            },
            run_scope: uuid::Uuid::new_v4(),
            last_intent: 0,
            fill_sequence: 0,
            terminal_sequence: 0,
            order_count: 0,
            fill_count: 0,
            journal_sha256: "c".repeat(64),
            capture_sha256: Some("d".repeat(64)),
            ems: None,
        };
        let error = output
            .finish(&receipt, Err(io::Error::other("timing failed")))
            .unwrap_err();
        assert!(
            matches!(error, EngineError::StopTimingRetention { boundary, timing } if boundary == "retained" && timing.contains("timing failed"))
        );
        let bytes = fs::read(output.boundary_path()).unwrap();
        assert_eq!(
            serde_json::from_slice::<CoherentCheckpointReceipt>(&bytes).unwrap(),
            receipt
        );
        receipt.checkpoint.cursor.ordinal += 1;
        let error = output.finish(&receipt, Ok(())).unwrap_err();
        assert!(
            matches!(error, EngineError::StopTimingRetention { boundary, timing } if boundary.contains("not acknowledged") && timing == "retained")
        );
        assert_eq!(fs::read(output.boundary_path()).unwrap(), bytes);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(output.boundary_path())
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o077,
                0
            );
        }
        fs::remove_dir_all(directory).unwrap();
    }
}
