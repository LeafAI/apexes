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
    guard.verify(path)?;
    Ok(guard)
}

impl JournalLock {
    pub(crate) fn verify(&self, path: &Path) -> Result<(), String> {
        let named = std::fs::symlink_metadata(path).map_err(|e| e.to_string())?;
        let held = self.0.metadata().map_err(|e| e.to_string())?;
        validate(&named).map_err(|e| e.to_string())?;
        validate(&held).map_err(|e| e.to_string())?;
        if (named.dev(), named.ino()) != (held.dev(), held.ino()) {
            return Err("journal lock identity changed".into());
        }
        Ok(())
    }
}

/// A local filesystem observation, not an authenticated history.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SnapshotStamp {
    dev: u64,
    ino: u64,
    len: u64,
    mtime: i64,
    mtime_nsec: i64,
    ctime: i64,
    ctime_nsec: i64,
}

// Count verification calls on the calling test thread, independently of
// other concurrent unit tests. No instrumentation in production builds.
#[cfg(test)]
std::thread_local! {
    static VERIFY_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn take_verify_calls() -> usize {
    VERIFY_CALLS.with(|count| count.replace(0))
}

impl SnapshotStamp {
    fn of(meta: &std::fs::Metadata) -> Self {
        Self {
            dev: meta.dev(),
            ino: meta.ino(),
            len: meta.len(),
            mtime: meta.mtime(),
            mtime_nsec: meta.mtime_nsec(),
            ctime: meta.ctime(),
            ctime_nsec: meta.ctime_nsec(),
        }
    }

    pub(crate) fn verify_name(&self, path: &Path) -> Result<(), String> {
        let meta = std::fs::symlink_metadata(path).map_err(|e| e.to_string())?;
        validate(&meta).map_err(|e| e.to_string())?;
        if *self != Self::of(&meta) {
            return Err("journal snapshot identity changed".into());
        }
        Ok(())
    }

    /// Compare the retained bytes using fixed scratch space, without
    /// allocating or serializing a second full snapshot.
    pub(crate) fn verify_bytes(
        &self,
        path: &Path,
        limit: u64,
        expected: &[u8],
    ) -> Result<(), String> {
        #[cfg(test)]
        VERIFY_CALLS.with(|count| count.set(count.get() + 1));
        if expected.is_empty() || expected.len() as u64 > limit {
            return Err("journal snapshot exceeds bounds".into());
        }
        let mut file = open_private(path, OFlags::RDONLY)
            .map_err(|e| format!("open journal snapshot: {e}"))?;
        let before = file.metadata().map_err(|e| e.to_string())?;
        validate(&before).map_err(|e| e.to_string())?;
        if *self != Self::of(&before) || before.len() != expected.len() as u64 {
            return Err("journal snapshot identity changed".into());
        }
        let mut scratch = [0u8; 8192];
        for chunk in expected.chunks(scratch.len()) {
            file.read_exact(&mut scratch[..chunk.len()])
                .map_err(|e| e.to_string())?;
            if chunk != &scratch[..chunk.len()] {
                return Err("journal snapshot continuity changed".into());
            }
        }
        if file.read(&mut scratch[..1]).map_err(|e| e.to_string())? != 0 {
            return Err("journal snapshot grew during read".into());
        }
        let after = file.metadata().map_err(|e| e.to_string())?;
        validate(&after).map_err(|e| e.to_string())?;
        if *self != Self::of(&after) {
            return Err("journal snapshot changed during read".into());
        }
        self.verify_name(path)
    }
}

pub(crate) fn read_stamped_snapshot(
    path: &Path,
    limit: u64,
) -> Result<(Vec<u8>, SnapshotStamp), String> {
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
        || SnapshotStamp::of(&before) != SnapshotStamp::of(&after)
        || SnapshotStamp::of(&before) != SnapshotStamp::of(&named)
    {
        return Err("journal snapshot changed during read".into());
    }
    Ok((bytes, SnapshotStamp::of(&after)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn read_snapshot(path: &Path, limit: u64) -> Result<Vec<u8>, String> {
        read_stamped_snapshot(path, limit).map(|(bytes, _)| bytes)
    }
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
    #[test]
    fn streaming_verification_compares_every_chunk_and_boundary() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("state");
        let raw: Vec<u8> = (0..(8192 * 3 + 7)).map(|i| (i % 251) as u8).collect();
        fs::write(&path, &raw).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        let (opened, stamp) = read_stamped_snapshot(&path, raw.len() as u64).unwrap();
        assert_eq!(opened, raw);
        stamp.verify_bytes(&path, raw.len() as u64, &raw).unwrap();
        // Use the stamp of the changed file to isolate byte comparison from
        // timestamp / identity checks (including coarse timestamp filesystems).
        for offset in [0, 8191, 8192, 16384, raw.len() - 1] {
            let mut changed = raw.clone();
            changed[offset] ^= 1;
            fs::write(&path, &changed).unwrap();
            let (_, current) = read_stamped_snapshot(&path, raw.len() as u64).unwrap();
            assert!(current.verify_bytes(&path, raw.len() as u64, &raw).is_err());
            current
                .verify_bytes(&path, raw.len() as u64, &changed)
                .unwrap();
        }
    }

    #[test]
    fn streaming_verification_refuses_empty_truncated_oversized_or_unsafe_bytes() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("state");
        let raw = vec![17; 8193];
        fs::write(&path, &raw).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        let (_, stamp) = read_stamped_snapshot(&path, 8193).unwrap();
        assert!(stamp.verify_bytes(&path, 8192, &raw).is_err());
        assert!(stamp.verify_bytes(&path, 8193, &[]).is_err());
        assert!(stamp.verify_bytes(&path, 8193, &raw[..8192]).is_err());
        let alias = root.path().join("alias");
        symlink(&path, &alias).unwrap();
        assert!(stamp.verify_bytes(&alias, 8193, &raw).is_err());
        fs::remove_file(alias).unwrap();
        fs::write(&path, &raw[..8192]).unwrap();
        assert!(stamp.verify_bytes(&path, 8193, &raw).is_err());
    }
}
