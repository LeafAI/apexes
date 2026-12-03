//! Offline portable research artifact transfer. Never executes a strategy.
use apexes_research::{ResearchClosure, ResearchStore};
use std::{
    error::Error,
    fs::File,
    io::{self, Write},
    path::Path,
};

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let mut stdout = io::stdout().lock();
    match args.first().and_then(|arg| arg.to_str()) {
        Some("export-result") if args.len() == 3 => {
            let id = args[2].to_str().ok_or("result ID must be UTF-8")?;
            let store = ResearchStore::open(Path::new(&args[1]))?;
            let bytes = ResearchClosure::export(&store, id)?.encode(id)?;
            stdout.write_all(&bytes)?;
        }
        Some("inspect-bundle") if args.len() == 3 => {
            let id = args[1].to_str().ok_or("result ID must be UTF-8")?;
            let closure = ResearchClosure::decode(File::open(&args[2])?, id)?;
            serde_json::to_writer_pretty(&mut stdout, &closure.inspect(id)?)?;
            writeln!(stdout)?;
        }
        Some("import-result") if args.len() == 4 => {
            let id = args[2].to_str().ok_or("result ID must be UTF-8")?;
            let closure = ResearchClosure::decode(File::open(&args[3])?, id)?;
            let store = ResearchStore::new(Path::new(&args[1]))?;
            serde_json::to_writer_pretty(&mut stdout, &closure.import(&store, id)?)?;
            writeln!(stdout)?;
        }
        _ => return Err("usage: research-artifacts export-result <store> <result-id> | inspect-bundle <result-id> <bundle.json> | import-result <store> <result-id> <bundle.json>".into()),
    }
    Ok(())
}
