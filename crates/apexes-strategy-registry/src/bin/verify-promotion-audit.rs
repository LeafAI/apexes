use apexes_strategy_registry::promotion::{AuditSelection, PromotionAudit};
use std::{
    fs::File,
    io::{Read, Write},
};
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.len() != 2 {
        return Err("usage: verify-promotion-audit <selection.json> <audit.json>".into());
    }
    let mut bytes = Vec::new();
    File::open(&args[0])?.take(4097).read_to_end(&mut bytes)?;
    if bytes.len() > 4096 {
        return Err("selection exceeds capacity".into());
    }
    let selection: AuditSelection = serde_json::from_slice(&bytes)?;
    selection.validate()?;
    let report = PromotionAudit::decode(File::open(&args[1])?, &selection)?.verify(&selection)?;
    let mut out = std::io::stdout().lock();
    serde_json::to_writer_pretty(&mut out, &report)?;
    writeln!(out)?;
    Ok(())
}
