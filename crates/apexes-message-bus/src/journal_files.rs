//! Private journal leaf operations. Parent directories must be trusted.
use rustix::fs::{Mode, OFlags};
use std::{fs::File, io, os::unix::fs::MetadataExt, path::Path};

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
