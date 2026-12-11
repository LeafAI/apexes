//! Offline selection of an independently pinned V7 diagnostic checkpoint.
//! No credentials, network, database, callback or execution authority.
use apexes_engine::futures_demo_v7_checkpoint::{CheckpointIdentity, load, verify_chain};
use sha2::{Digest, Sha256};
use std::{io::Write, path::Path, process::ExitCode};

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.len() != 5 {
        return Err(
            "expected directory sequence head-sha256 owner-sha256 epoch:session-uuid".into(),
        );
    }
    let (epoch, session) = args[4].split_once(':').ok_or("invalid epoch/session")?;
    let policy_sha = format!("{:x}", Sha256::digest(b"apexes-v7-diagnostic-policy-v1"));
    let id = CheckpointIdentity::new(
        args[3].clone(),
        epoch.parse()?,
        session.parse()?,
        policy_sha,
    )?;
    let dir = Path::new(&args[0]);
    let selected = load(dir, args[1].parse()?, &args[2], &id)?;
    let value = serde_json::to_value(selected.record())?;
    verify_chain(dir, selected)?;
    let mut out = std::io::stdout().lock();
    serde_json::to_writer_pretty(
        &mut out,
        &serde_json::json!({
            "selected_checkpoint":value,
            "selected_head_sha256":args[2],
            "local_chain_verified":true,
            "oms_recovery_verified":false,
            "resume_authorized":false,
            "live_execution_authorized":false
        }),
    )?;
    writeln!(out)?;
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("V7 checkpoint verification refused: {e}");
            ExitCode::FAILURE
        }
    }
}
