//! Local cooperative serialization of mutating operations on one session.
//! Keep the lock inode even after forget; unlinking a held advisory lock
//! would let another process create a new inode and enter concurrently.

use rustix::fs::{Mode, OFlags};
use std::fs::{File, TryLockError};
use std::os::unix::fs::{MetadataExt, PermissionsExt};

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

pub(crate) fn validate_private(meta: &std::fs::Metadata) -> std::io::Result<()> {
    if !meta.is_file()
        || meta.nlink() != 1
        || meta.uid() != rustix::process::geteuid().as_raw()
        || meta.permissions().mode() & 0o7777 != 0o600
    {
        return Err(std::io::Error::other(
            "expected owner-only singly linked regular session file",
        ));
    }
    Ok(())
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
        // Trusted parents are still required; refuse unsafe leaf descriptors.
        let fd = rustix::fs::open(
            &path,
            OFlags::RDWR | OFlags::CREATE | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )
        .map_err(|error| io(error.into()))?;
        let file = File::from(fd);
        let meta = file.metadata().map_err(io)?;
        validate_private(&meta).map_err(io)?;
        match file.try_lock() {
            Ok(()) => {
                let guard = SessionLock(file);
                let held = guard.0.metadata().map_err(io)?;
                let named = std::fs::symlink_metadata(&path).map_err(io)?;
                validate_private(&held).map_err(io)?;
                validate_private(&named).map_err(io)?;
                if (held.dev(), held.ino()) != (named.dev(), named.ino()) {
                    return Err(io(std::io::Error::other("session lock identity changed")));
                }
                Ok(guard)
            }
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
    fn linked_and_special_lock_leaves_are_refused() {
        let home = std::env::temp_dir().join(format!("apexes-lock-{}", uuid::Uuid::new_v4()));
        let supervisor = Supervisor::new(&home);
        let id = SessionId::parse("fixture").unwrap();
        drop(supervisor.lock_session(&id).unwrap());
        let path = supervisor.paths.session_lock(&id);
        let alias = home.join("alias");
        std::fs::hard_link(&path, &alias).unwrap();
        assert!(supervisor.lock_session(&id).is_err());
        std::fs::remove_file(&alias).unwrap();
        assert!(supervisor.lock_session(&id).is_ok());
        std::fs::remove_file(&path).unwrap();
        let status = std::process::Command::new("mkfifo")
            .arg(&path)
            .status()
            .expect("mkfifo utility must be available on supported Unix hosts");
        assert!(status.success(), "mkfifo failed for {path:?}");
        assert!(supervisor.lock_session(&id).is_err());
        std::fs::remove_file(&path).unwrap();
        assert!(supervisor.lock_session(&id).is_ok());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o4600)).unwrap();
        assert!(supervisor.lock_session(&id).is_err());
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
