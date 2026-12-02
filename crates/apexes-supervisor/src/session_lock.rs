//! Local cooperative serialization of mutating operations on one session.
//! Keep the lock inode even after forget; unlinking a held advisory lock
//! would let another process create a new inode and enter concurrently.

use std::fs::{File, OpenOptions, TryLockError};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

use crate::{SessionId, Supervisor, SupervisorError};

impl Supervisor {
    /// A distinct file descriptor for every operation. Closing the file
    /// releases its lock, including on early errors or unwind.
    pub(crate) fn lock_session(&self, id: &SessionId) -> Result<File, SupervisorError> {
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
                return Err(io(std::io::Error::other("session lock is not a regular file")));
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
            return Err(io(std::io::Error::other("session lock must be a private regular file")));
        }
        match file.try_lock() {
            Ok(()) => Ok(file),
            Err(TryLockError::WouldBlock) => Err(SupervisorError::SessionBusy {
                session_id: id.to_string(),
            }),
            Err(TryLockError::Error(error)) => Err(io(error)),
        }
    }
}
