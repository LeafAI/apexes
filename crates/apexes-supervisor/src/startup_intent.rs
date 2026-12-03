//! Persistent fail-closed intent for the spawn-to-PID-publication window.
//! No Drop cleanup: an interrupted or ambiguous startup must remain blocked.
use crate::session_lock::validate_private;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::PathBuf;

use crate::{SessionId, Supervisor, SupervisorError};

pub(crate) struct StartupIntent {
    path: PathBuf,
    file: File,
    identity: MarkerIdentity,
}

type MarkerIdentity = (u64, u64, u64, i64, i64, i64, i64);

fn identity(meta: &std::fs::Metadata) -> MarkerIdentity {
    (
        meta.dev(),
        meta.ino(),
        meta.len(),
        meta.mtime(),
        meta.mtime_nsec(),
        meta.ctime(),
        meta.ctime_nsec(),
    )
}

impl StartupIntent {
    fn io(&self, action: &'static str, source: std::io::Error) -> SupervisorError {
        SupervisorError::Io {
            action,
            path: self.path.clone(),
            source,
        }
    }

    fn sync_parent(&self) -> Result<(), SupervisorError> {
        let parent = self.path.parent().ok_or_else(|| {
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
        let held = self
            .file
            .metadata()
            .map_err(|e| self.io("inspect startup marker", e))?;
        let named = std::fs::symlink_metadata(&self.path)
            .map_err(|e| self.io("inspect startup marker", e))?;
        for meta in [&held, &named] {
            validate_private(meta).map_err(|e| self.io("validate startup marker", e))?;
            if identity(meta) != self.identity {
                return Err(self.io(
                    "validate startup marker",
                    std::io::Error::other("startup marker identity changed"),
                ));
            }
        }
        std::fs::remove_file(&self.path)
            .map_err(|error| self.io("remove startup marker", error))?;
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
        let path = self.paths.session_starting(id);
        let io = |action, source| SupervisorError::Io {
            action,
            path: path.clone(),
            source,
        };
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .map_err(|error| io("create startup marker", error))?;
        file.write_all(b"startup unresolved\n")
            .and_then(|()| file.sync_all())
            .map_err(|error| io("persist startup marker", error))?;
        let meta = file
            .metadata()
            .map_err(|error| io("inspect startup marker", error))?;
        validate_private(&meta).map_err(|error| io("validate startup marker", error))?;
        let named = std::fs::symlink_metadata(&path)
            .map_err(|error| io("inspect startup marker", error))?;
        validate_private(&named).map_err(|error| io("validate startup marker", error))?;
        if identity(&meta) != identity(&named) {
            return Err(io(
                "validate startup marker",
                std::io::Error::other("startup marker identity changed"),
            ));
        }
        let intent = StartupIntent {
            path,
            file,
            identity: identity(&meta),
        };
        intent.sync_parent()?;
        Ok(intent)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn changed_or_replaced_marker_cannot_be_cleared() {
        let home = std::env::temp_dir().join(format!("apexes-intent-{}", uuid::Uuid::new_v4()));
        let supervisor = Supervisor::new(&home);
        let id = SessionId::parse("fixture").unwrap();
        let _lock = supervisor.lock_session(&id).unwrap();
        let path = supervisor.paths.session_starting(&id);
        let intent = supervisor.begin_startup_intent(&id).unwrap();
        std::fs::write(&path, b"changed evidence").unwrap();
        assert!(intent.clear().is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"changed evidence");
        assert!(supervisor.check_startup_intent(&id).is_err());
        std::fs::remove_file(&path).unwrap();
        let intent = supervisor.begin_startup_intent(&id).unwrap();
        let old = home.join("old-marker");
        std::fs::rename(&path, &old).unwrap();
        let replacement = supervisor.begin_startup_intent(&id).unwrap();
        assert!(intent.clear().is_err());
        assert!(supervisor.check_startup_intent(&id).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"startup unresolved\n");
        replacement.clear().unwrap();
        assert!(old.exists());
        std::fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn unresolved_intent_survives_drop_and_refuses_replacement() {
        let home = std::env::temp_dir().join(format!("apexes-intent-{}", uuid::Uuid::new_v4()));
        let supervisor = Supervisor::new(&home);
        let id = SessionId::parse("fixture").unwrap();
        let _lock = supervisor.lock_session(&id).unwrap();
        let intent = supervisor.begin_startup_intent(&id).unwrap();
        let path = supervisor.paths.session_starting(&id);
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert!(supervisor.begin_startup_intent(&id).is_err());
        drop(intent);
        assert!(matches!(
            supervisor.check_startup_intent(&id),
            Err(SupervisorError::SessionStartupUnresolved { .. })
        ));
        std::fs::remove_file(&path).unwrap();
        supervisor
            .begin_startup_intent(&id)
            .unwrap()
            .clear()
            .unwrap();
        assert!(supervisor.check_startup_intent(&id).is_ok());
        std::fs::remove_dir_all(home).unwrap();
    }
}
