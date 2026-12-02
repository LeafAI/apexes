//! Local cooperative serialization of mutating operations on one session.
//! Keep the lock inode even after forget; unlinking a held advisory lock
//! would let another process create a new inode and enter concurrently.

use std::fs::{File, OpenOptions, TryLockError};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

use crate::{SessionId, Supervisor, SupervisorError};

/// Release explicitly before closing: a concurrent fork can briefly retain
/// a duplicate of the open file description even with close-on-exec set.
#[derive(Debug)]
pub(crate) struct SessionLock(File);

impl Drop for SessionLock {
    fn drop(&mut self) {
        if let Err(error) = self.0.unlock() {
            tracing::warn!(%error, "could not explicitly unlock session operation");
        }
    }
}

impl Supervisor {
    /// A distinct file descriptor for every operation, with explicit RAII
    /// unlock on ordinary returns and unwind.
    pub(crate) fn lock_session(&self, id: &SessionId) -> Result<SessionLock, SupervisorError> {
        let path = self.paths.session_lock(id);
        let io = |source| SupervisorError::Io {
            action: "lock session",
            path: path.clone(),
            source,
        };
        std::fs::create_dir_all(self.paths.sessions_dir()).map_err(io)?;
        // The supervisor home must be private and controlled by its owner.
        // Refuse obvious nonregular files; this is not an adversarial
        // directory traversal defense against concurrent local writers.
        match std::fs::symlink_metadata(&path) {
            Ok(meta) if !meta.is_file() => {
                return Err(io(std::io::Error::other(
                    "session lock is not a regular file",
                )));
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(io(error)),
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(&path)
            .map_err(io)?;
        let meta = file.metadata().map_err(io)?;
        if !meta.is_file() || meta.permissions().mode() & 0o777 != 0o600 {
            return Err(io(std::io::Error::other(
                "session lock must be a private regular file",
            )));
        }
        match file.try_lock() {
            Ok(()) => Ok(SessionLock(file)),
            Err(TryLockError::WouldBlock) => Err(SupervisorError::SessionBusy {
                session_id: id.to_string(),
            }),
            Err(TryLockError::Error(error)) => Err(io(error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lock_is_exclusive_per_session_and_released_on_drop() {
        let home = std::env::temp_dir().join(format!("apexes-lock-{}", uuid::Uuid::new_v4()));
        let first = Supervisor::new(&home);
        let second = Supervisor::new(&home);
        let a = SessionId::parse("session-a").unwrap();
        let b = SessionId::parse("session-b").unwrap();
        let guard = first.lock_session(&a).unwrap();
        assert!(matches!(
            second.lock_session(&a).unwrap_err(),
            SupervisorError::SessionBusy { .. }
        ));
        let other = second.lock_session(&b).unwrap();
        // Model a fork that has not yet exec'd: a duplicate description
        // remains open, but dropping the operation guard must unlock it.
        let inherited = guard.0.try_clone().unwrap();
        drop(guard);
        let again = second.lock_session(&a).unwrap();
        assert_eq!(
            again.0.metadata().unwrap().permissions().mode() & 0o777,
            0o600
        );
        drop((again, other, inherited));
        std::fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn nonregular_and_nonprivate_locks_are_refused() {
        let home = std::env::temp_dir().join(format!("apexes-lock-{}", uuid::Uuid::new_v4()));
        let supervisor = Supervisor::new(&home);
        let id = SessionId::parse("session-a").unwrap();
        std::fs::create_dir_all(supervisor.paths.sessions_dir()).unwrap();
        let path = supervisor.paths.session_lock(&id);
        std::fs::create_dir(&path).unwrap();
        assert!(supervisor.lock_session(&id).is_err());
        std::fs::remove_dir(&path).unwrap();
        std::fs::write(&path, "").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(supervisor.lock_session(&id).is_err());
        std::fs::remove_file(&path).unwrap();
        std::os::unix::fs::symlink(home.join("missing"), &path).unwrap();
        assert!(supervisor.lock_session(&id).is_err());
        std::fs::remove_dir_all(home).unwrap();
    }
}
