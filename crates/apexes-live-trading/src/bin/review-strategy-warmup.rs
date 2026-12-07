//! Inspect independently selected warm-up evidence with no live startup.
use apexes_live_trading::warmup_review::{SelectedFile, SelectedWarmup, review_selected_warmup};
use std::{
    collections::HashMap,
    io::{self, Write},
    path::Path,
    process::ExitCode,
};

const USAGE: &str = "Usage: review-strategy-warmup --selection FILE --selection-sha256 SHA256 --opening FILE --opening-sha256 SHA256 --instruments FILE --instruments-sha256 SHA256 --observations FILE --observations-sha256 SHA256 --script FILE";

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let mut values = HashMap::new();
    while let Some(flag) = args.next() {
        if flag == "--help" && values.is_empty() && args.next().is_none() {
            println!("{USAGE}");
            return Ok(());
        }
        let flag = flag.into_string().map_err(|_| "invalid option")?;
        if !matches!(
            flag.as_str(),
            "--selection"
                | "--selection-sha256"
                | "--opening"
                | "--opening-sha256"
                | "--instruments"
                | "--instruments-sha256"
                | "--observations"
                | "--observations-sha256"
                | "--script"
        ) {
            return Err("invalid option".into());
        }
        let value = args.next().ok_or("missing option value")?;
        if value.is_empty() || values.insert(flag, value).is_some() {
            return Err("missing or duplicate option".into());
        }
    }
    let file = |name: &str| -> Result<SelectedFile<'_>, Box<dyn std::error::Error>> {
        Ok(SelectedFile {
            path: Path::new(values.get(name).ok_or("missing file")?),
            sha256: values
                .get(&format!("{name}-sha256"))
                .ok_or("missing digest")?
                .to_str()
                .ok_or("invalid digest")?,
        })
    };
    let selected = SelectedWarmup {
        recovery: file("--selection")?,
        opening: file("--opening")?,
        instruments: file("--instruments")?,
        observations: file("--observations")?,
        script: Path::new(values.get("--script").ok_or("missing script")?),
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let _enter = runtime.enter();
    let receipt = review_selected_warmup(selected)?;
    let bytes = serde_json::to_vec(&receipt)?;
    let mut stdout = io::stdout().lock();
    stdout.write_all(&bytes)?;
    stdout.write_all(b"\n")?;
    stdout.flush()?;
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        // Do not emit script text, parameters, paths or observation contents.
        Err(_) => {
            eprintln!("Warm-up evidence review refused");
            ExitCode::FAILURE
        }
    }
}
