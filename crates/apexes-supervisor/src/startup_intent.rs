//! Persistent fail-closed intent for the spawn-to-PID-publication window.
//! No Drop cleanup: an interrupted or ambiguous startup must remain blocked.
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;

use crate::{SessionId, Supervisor, SupervisorError};

pub(crate) struct StartupIntent(PathBuf);

impl StartupIntent {
    fn io(&self, action: &'static str, source: std::io::Error) -> SupervisorError {
        SupervisorError::Io {
            action,
            path: self.0.clone(),
            source,
        }
    }

    fn sync_parent(&self) -> Result<(), SupervisorError> {
        let parent = self.0.parent().ok_or_else(|| {
            self.io(
                "sync startup marker directory",
                std::io::Error::other("missing parent"),
            )
        })?;
        File::open(parent)
            .and_then(|file| file.sync_all())
            .map_err(|error| self.io("sync startup marker directory", error))
    }

    pub(crate) fn clear(self) -> Result<(), SupervisorError> {
        std::fs::remove_file(&self.0).map_err(|error| self.io("remove startup marker", error))?;
        self.sync_parent()
    }
}

impl Supervisor {
    pub(crate) fn check_startup_intent(&self, id: &SessionId) -> Result<(), SupervisorError> {
        let path = self.paths.session_starting(id);
        match std::fs::symlink_metadata(&path) {
            Ok(_) => Err(SupervisorError::SessionStartupUnresolved {
                session_id: id.to_string(),
            }),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(source) => Err(SupervisorError::Io {
                action: "inspect startup marker",
                path,
                source,
            }),
        }
    }

    // Caller holds the per-session operation lock. Even an empty marker is
    // ambiguous; an exclusive create cannot overwrite prior evidence.
    pub(crate) fn begin_startup_intent(
        &self,
        id: &SessionId,
    ) -> Result<StartupIntent, SupervisorError> {
        let intent = StartupIntent(self.paths.session_starting(id));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&intent.0)
            .map_err(|error| intent.io("create startup marker", error))?;
        file.write_all(b"startup unresolved\n")
            .and_then(|()| file.sync_all())
            .map_err(|error| intent.io("persist startup marker", error))?;
        intent.sync_parent()?;
        Ok(intent)
    }
}
