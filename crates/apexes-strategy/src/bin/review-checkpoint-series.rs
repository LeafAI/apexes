//! Review selected checkpoint samples without loading a strategy.
use apexes_strategy::checkpoint::series_review::{MAX_MANIFEST_BYTES, ReviewError, review_series};
use std::{
    fs::{self, File},
    io::{self, Read, Write},
    path::Path,
    process::ExitCode,
};

fn read_bounded(path: &Path, limit: usize) -> io::Result<Vec<u8>> {
    // The operator must control the directory and its ancestors. Leaf
    // checks are not a hostile-filesystem isolation guarantee.
    let before = fs::symlink_metadata(path)?;
    if !before.is_file() || before.len() == 0 || before.len() > limit as u64 {
        return Err(io::Error::other("invalid selected input"));
    }
    let file = File::open(path)?;
    let opened = file.metadata()?;
    if !opened.is_file() || opened.len() != before.len() {
        return Err(io::Error::other("selected input changed"));
    }
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 != opened.len() || bytes.len() > limit {
        return Err(io::Error::other("selected input changed or exceeded bound"));
    }
    Ok(bytes)
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.len() != 3 {
        return Err("expected manifest path, manifest SHA-256, checkpoint directory".into());
    }
    let root = Path::new(&args[2]);
    if !fs::symlink_metadata(root)?.is_dir() {
        return Err("invalid checkpoint directory".into());
    }
    let manifest = read_bounded(Path::new(&args[0]), MAX_MANIFEST_BYTES)?;
    let selected_sha = args[1].to_str().ok_or("invalid manifest digest")?;
    let result = review_series(&manifest, selected_sha, |cursor, limit| {
        let path = root.join(format!("checkpoint-{}.json", cursor.ordinal));
        read_bounded(&path, limit).map_err(|_| ReviewError::Read)
    })?;
    let mut bytes = serde_json::to_vec_pretty(&result)?;
    bytes.push(b'\n');
    io::stdout().lock().write_all(&bytes)?;
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(_) => {
            eprintln!("Checkpoint series review refused");
            ExitCode::FAILURE
        }
    }
}
