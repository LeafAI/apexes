//! Tokens and private files. Secrets only ever travel by environment
//! variable and `0600` file -- never on a command line, never in a launch
//! config.

use rustix::fs::{Mode, OFlags};
use std::fs::File;
use std::io::{Read, Write};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::Path;

use crate::error::SupervisorError;

/// 64 hex characters from the operating system's random source (two v4
/// UUIDs, each 122 random bits); well over the engine's 16-character
/// minimum.
pub fn generate_token() -> String {
    format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}

fn io_error(action: &'static str, path: &Path, source: std::io::Error) -> SupervisorError {
    SupervisorError::Io {
        action,
        path: path.to_path_buf(),
        source,
    }
}

// Parent directories must be trusted. Refuse unsafe leaf identities on the
// descriptor itself; nonblocking opens avoid hanging on an unexpected FIFO.
fn open_leaf(path: &Path, flags: OFlags) -> std::io::Result<File> {
    let fd = rustix::fs::open(
        path,
        flags | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::RUSR | Mode::WUSR,
    )?;
    let file = File::from(fd);
    let meta = file.metadata()?;
    if !meta.is_file() || meta.nlink() != 1 || meta.uid() != rustix::process::geteuid().as_raw() {
        return Err(std::io::Error::other(
            "private file must be regular, singly linked and owned by the effective user",
        ));
    }
    Ok(file)
}

/// Writes `contents` to `path`, readable and writable by the owner only,
/// creating parent directories. Re-tightens the mode if the file existed.
pub fn write_private(path: &Path, contents: &str) -> Result<(), SupervisorError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| io_error("create directory", parent, e))?;
    }
    let mut file =
        open_leaf(path, OFlags::WRONLY | OFlags::CREATE).map_err(|e| io_error("write", path, e))?;
    file.set_permissions(std::fs::Permissions::from_mode(0o600))
        .map_err(|e| io_error("restrict permissions of", path, e))?;
    file.set_len(0).map_err(|e| io_error("truncate", path, e))?;
    file.write_all(contents.as_bytes())
        .map_err(|e| io_error("write", path, e))
}

/// A private log file opened for appending (children write their output
/// here, so it must not be world-readable).
pub fn open_private_log(path: &Path) -> Result<std::fs::File, SupervisorError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| io_error("create directory", parent, e))?;
    }
    let file = open_leaf(path, OFlags::WRONLY | OFlags::CREATE | OFlags::APPEND)
        .map_err(|e| io_error("open log", path, e))?;
    file.set_permissions(std::fs::Permissions::from_mode(0o600))
        .map_err(|e| io_error("restrict permissions of", path, e))?;
    Ok(file)
}

const MAX_TOKEN_BYTES: u64 = 4096;

pub fn read_trimmed(path: &Path) -> Option<String> {
    let file = open_leaf(path, OFlags::RDONLY).ok()?;
    let meta = file.metadata().ok()?;
    if meta.permissions().mode() & 0o7777 != 0o600 || meta.len() > MAX_TOKEN_BYTES {
        return None;
    }
    let mut text = String::new();
    file.take(MAX_TOKEN_BYTES + 1)
        .read_to_string(&mut text)
        .ok()?;
    if text.len() as u64 > MAX_TOKEN_BYTES {
        return None;
    }
    let trimmed = text.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "apexes-sup-{name}-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn tokens_are_long_hex_and_distinct() {
        let a = generate_token();
        let b = generate_token();
        assert_ne!(a, b);
        assert_eq!(a.len(), 64);
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
        assert!(a.len() >= apexes_security::MIN_TOKEN_LEN);
    }

    #[test]
    fn private_files_are_owner_only_even_if_they_existed_wider() {
        let dir = temp_dir("private");
        let path = dir.join("nested/a.token");
        write_private(&path, "secret\n").unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        // Widen it, then write again: the mode must be tightened back.
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        write_private(&path, "secret2\n").unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(read_trimmed(&path).as_deref(), Some("secret2"));
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn logs_are_private_and_append() {
        let dir = temp_dir("log");
        let path = dir.join("x.log");
        {
            let mut f = open_private_log(&path).unwrap();
            writeln!(f, "one").unwrap();
        }
        {
            let mut f = open_private_log(&path).unwrap();
            writeln!(f, "two").unwrap();
        }
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "one\ntwo\n");
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn unsafe_leaf_paths_never_modify_the_target() {
        let dir = temp_dir("unsafe-leaf");
        let target = dir.join("target");
        write_private(&target, "original").unwrap();
        let leaf = dir.join("leaf");
        std::os::unix::fs::symlink(&target, &leaf).unwrap();
        for hardlink in [false, true] {
            if hardlink {
                std::fs::remove_file(&leaf).unwrap();
                std::fs::hard_link(&target, &leaf).unwrap();
            }
            assert!(write_private(&leaf, "replacement").is_err());
            assert!(open_private_log(&leaf).is_err());
            assert!(read_trimmed(&leaf).is_none());
            assert_eq!(std::fs::read_to_string(&target).unwrap(), "original");
        }
        std::fs::remove_file(&leaf).unwrap();
        std::fs::create_dir(&leaf).unwrap();
        assert!(write_private(&leaf, "replacement").is_err());
        assert!(open_private_log(&leaf).is_err());
        assert!(read_trimmed(&leaf).is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn fifo_is_refused_without_waiting_for_a_peer() {
        let dir = temp_dir("fifo");
        let path = dir.join("fifo");
        let status = std::process::Command::new("mkfifo")
            .arg(&path)
            .status()
            .expect("mkfifo utility must be available on supported Unix hosts");
        assert!(status.success(), "mkfifo failed for {path:?}");
        assert!(read_trimmed(&path).is_none());
        assert!(write_private(&path, "secret").is_err());
        assert!(open_private_log(&path).is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn existing_logs_are_restricted_and_token_reads_are_bounded() {
        let dir = temp_dir("private-bounds");
        let log = dir.join("log");
        std::fs::write(&log, "before\n").unwrap();
        std::fs::set_permissions(&log, std::fs::Permissions::from_mode(0o644)).unwrap();
        let mut file = open_private_log(&log).unwrap();
        assert_eq!(
            file.metadata().unwrap().permissions().mode() & 0o7777,
            0o600
        );
        writeln!(file, "after").unwrap();
        assert_eq!(std::fs::read_to_string(&log).unwrap(), "before\nafter\n");
        let token = dir.join("token");
        write_private(&token, "valid").unwrap();
        std::fs::set_permissions(&token, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(read_trimmed(&token).is_none());
        write_private(&token, &"a".repeat(MAX_TOKEN_BYTES as usize)).unwrap();
        assert_eq!(
            read_trimmed(&token).unwrap().len(),
            MAX_TOKEN_BYTES as usize
        );
        write_private(&token, &"a".repeat(MAX_TOKEN_BYTES as usize + 1)).unwrap();
        assert!(read_trimmed(&token).is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn reading_a_missing_or_empty_file_is_none() {
        let dir = temp_dir("read");
        assert_eq!(read_trimmed(&dir.join("nope")), None);
        write_private(&dir.join("empty"), "  \n").unwrap();
        assert_eq!(read_trimmed(&dir.join("empty")), None);
        std::fs::remove_dir_all(dir).ok();
    }
}
