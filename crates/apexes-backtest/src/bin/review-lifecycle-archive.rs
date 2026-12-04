//! Offline review of exact selected completed-replay evidence.
use apexes_backtest::lifecycle_archive::{review_intent_window, review_selected};
use std::{
    fs::{self, File},
    io::{self, Read, Write},
    path::Path,
    process::ExitCode,
};

const LIMIT: u64 = 64 * 1024 * 1024;

fn read_selected(path: &Path) -> io::Result<Vec<u8>> {
    // Callers must control the ancestors and keep the inputs immutable.
    // The exact bytes read (not a later reopen) are checked by the reviewer.
    let before = fs::symlink_metadata(path)?;
    if !before.is_file() || before.len() == 0 || before.len() > LIMIT {
        return Err(io::Error::other("invalid selected input"));
    }
    let file = File::open(path)?;
    let opened = file.metadata()?;
    if !opened.is_file() || opened.len() != before.len() {
        return Err(io::Error::other("input changed"));
    }
    let mut bytes = Vec::new();
    file.take(LIMIT + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 != opened.len() || bytes.len() as u64 > LIMIT {
        return Err(io::Error::other("input changed or exceeds limit"));
    }
    Ok(bytes)
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.len() != 4 && args.len() != 7 {
        return Err("expected report path, report SHA-256, archive path, archive SHA-256 [--intent-window FIRST LAST]".into());
    }
    let window = if args.len() == 7 {
        if args[4] != "--intent-window" {
            return Err("invalid review option".into());
        }
        Some((
            args[5]
                .to_str()
                .ok_or("invalid first ordinal")?
                .parse::<u64>()?,
            args[6]
                .to_str()
                .ok_or("invalid last ordinal")?
                .parse::<u64>()?,
        ))
    } else {
        None
    };
    let report = read_selected(Path::new(&args[0]))?;
    let archive = read_selected(Path::new(&args[2]))?;
    let report_sha = args[1].to_str().ok_or("invalid report digest")?;
    let archive_sha = args[3].to_str().ok_or("invalid archive digest")?;
    let mut output = if let Some((first, last)) = window {
        serde_json::to_vec_pretty(&review_intent_window(
            &report,
            report_sha,
            &archive,
            archive_sha,
            first,
            last,
        )?)?
    } else {
        serde_json::to_vec_pretty(&review_selected(
            &report,
            report_sha,
            &archive,
            archive_sha,
        )?)?
    };
    output.push(b'\n');
    io::stdout().lock().write_all(&output)?;
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(_) => {
            eprintln!("Lifecycle archive review refused");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[test]
    fn selected_reader_refuses_empty_oversized_and_nonregular_inputs() {
        let directory =
            std::env::temp_dir().join(format!("apexes-review-reader-{}", Uuid::new_v4()));
        fs::create_dir(&directory).unwrap();
        let path = directory.join("input");
        assert!(read_selected(&path).is_err());
        assert!(read_selected(&directory).is_err());
        fs::write(&path, b"").unwrap();
        assert!(read_selected(&path).is_err());
        fs::write(&path, b"selected").unwrap();
        assert_eq!(read_selected(&path).unwrap(), b"selected");
        File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(LIMIT + 1)
            .unwrap();
        assert!(read_selected(&path).is_err());
        #[cfg(unix)]
        {
            let link = directory.join("link");
            std::os::unix::fs::symlink(&path, &link).unwrap();
            assert!(read_selected(&link).is_err());
        }
        fs::remove_dir_all(directory).unwrap();
    }
}
