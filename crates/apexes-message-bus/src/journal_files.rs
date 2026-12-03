//! Private journal leaf operations. Parent directories must be trusted.
use rustix::fs::{Mode, OFlags};
use std::{
    fs::File,
    io::{self, Read},
    os::unix::fs::MetadataExt,
    path::Path,
};

fn open_private(path: &Path, flags: OFlags) -> io::Result<File> {
    let fd = rustix::fs::open(
        path,
        flags | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::RUSR | Mode::WUSR,
    )?;
    let file = File::from(fd);
    validate(&file.metadata()?)?;
    Ok(file)
}

fn validate(meta: &std::fs::Metadata) -> io::Result<()> {
    if !meta.is_file()
        || meta.nlink() != 1
        || meta.uid() != rustix::process::geteuid().as_raw()
        || meta.mode() & 0o7777 != 0o600
    {
        return Err(io::Error::other(
            "expected owner-only singly linked regular journal file",
        ));
    }
    Ok(())
}

pub(crate) struct JournalLock(File);

impl Drop for JournalLock {
    fn drop(&mut self) {
        // A concurrent fork may temporarily inherit the open description.
        if let Err(error) = self.0.unlock() {
            tracing::warn!(%error, "could not explicitly unlock durable journal");
        }
    }
}

pub(crate) fn lock(path: &Path, create: bool) -> Result<JournalLock, String> {
    let flags = OFlags::RDWR
        | if create {
            OFlags::CREATE | OFlags::EXCL
        } else {
            OFlags::empty()
        };
    let file = open_private(path, flags).map_err(|e| format!("open journal lock: {e}"))?;
    file.try_lock()
        .map_err(|e| format!("exclusive journal lock: {e}"))?;
    let guard = JournalLock(file);
    let named = std::fs::symlink_metadata(path).map_err(|e| e.to_string())?;
    let held = guard.0.metadata().map_err(|e| e.to_string())?;
    validate(&named).map_err(|e| e.to_string())?;
    validate(&held).map_err(|e| e.to_string())?;
    if (named.dev(), named.ino()) != (held.dev(), held.ino()) {
        return Err("journal lock identity changed".into());
    }
    Ok(guard)
}

fn identity(meta: &std::fs::Metadata) -> (u64, u64, u64, i64, i64, i64, i64) {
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

pub(crate) fn read_snapshot(path: &Path, limit: u64) -> Result<Vec<u8>, String> {
    let mut file =
        open_private(path, OFlags::RDONLY).map_err(|e| format!("open journal snapshot: {e}"))?;
    let before = file.metadata().map_err(|e| e.to_string())?;
    if before.len() == 0 || before.len() > limit {
        return Err("journal snapshot exceeds bounds".into());
    }
    let mut bytes = Vec::new();
    (&mut file)
        .take(limit + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| e.to_string())?;
    let after = file.metadata().map_err(|e| e.to_string())?;
    let named = std::fs::symlink_metadata(path).map_err(|e| e.to_string())?;
    validate(&after).map_err(|e| e.to_string())?;
    validate(&named).map_err(|e| e.to_string())?;
    if bytes.len() as u64 != before.len()
        || identity(&before) != identity(&after)
        || identity(&before) != identity(&named)
    {
        return Err("journal snapshot changed during read".into());
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::{PermissionsExt, symlink};

    #[test]
    fn normal_drop_unlocks_even_with_inherited_description() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("lock");
        let guard = lock(&path, true).unwrap();
        let inherited = guard.0.try_clone().unwrap();
        assert!(lock(&path, false).is_err());
        drop(guard);
        let next = lock(&path, false).unwrap();
        assert!(lock(&path, false).is_err());
        drop(inherited);
        drop(next);
        assert!(lock(&path, false).is_ok());
    }

    #[test]
    fn unsafe_leaves_and_bounds_are_refused() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("state");
        let alias = root.path().join("alias");
        fs::write(&path, b"abc").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(read_snapshot(&path, 3).unwrap(), b"abc");
        assert!(read_snapshot(&path, 2).is_err());
        symlink(&path, &alias).unwrap();
        assert!(read_snapshot(&alias, 3).is_err());
        assert!(lock(&alias, false).is_err());
        fs::remove_file(&alias).unwrap();
        fs::hard_link(&path, &alias).unwrap();
        assert!(read_snapshot(&path, 3).is_err());
        assert!(lock(&path, false).is_err());
        fs::remove_file(&alias).unwrap();
        // rustix intentionally does not expose mkfifoat on Apple targets.
        #[cfg(not(target_vendor = "apple"))]
        {
            rustix::fs::mkfifoat(rustix::fs::CWD, &alias, Mode::RUSR | Mode::WUSR).unwrap();
            assert!(read_snapshot(&alias, 3).is_err());
            assert!(lock(&alias, false).is_err());
        }
        assert!(read_snapshot(root.path(), 3).is_err());
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(read_snapshot(&path, 3).is_err());
        assert!(lock(&path, false).is_err());
    }
}
