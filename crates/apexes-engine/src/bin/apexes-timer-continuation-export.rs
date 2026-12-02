//! Offline retention of independently selected execution-free continuation
//! evidence. Never applies a checkpoint or starts a trading session.
use apexes_backtest::{
    continued_timer_capture::{ContinuedTimerCapture, ContinuedTimerOpening},
    supplemental_timer_evidence::{CapturedSupplementalTimers, SupplementalTimerReceipt},
};
use apexes_engine::evidence_input::{read_bounded_regular, read_observation_scope};
use apexes_strategy::checkpoint::CheckpointReceipt;
use clap::Parser;
use std::{io, path::PathBuf};

#[derive(Parser)]
struct Cli {
    /// Independently retained predecessor checkpoint receipt.
    #[arg(long)]
    predecessor: PathBuf,
    /// Independently retained predecessor supplemental receipt.
    #[arg(long)]
    previous_receipt: PathBuf,
    /// Canonical predecessor supplemental capture.
    #[arg(long)]
    previous: PathBuf,
    /// Independently chosen venue/symbol scope.
    #[arg(long)]
    scope: PathBuf,
    /// Canonical execution-free continuation capture.
    #[arg(long)]
    capture: PathBuf,
    /// Independently retained SHA-256 of the continuation bytes.
    #[arg(long)]
    expected_sha256: String,
    /// Exclusive new private file; never overwritten.
    #[arg(long)]
    output: PathBuf,
}

fn retain(cli: Cli) -> io::Result<()> {
    if cli.expected_sha256.len() != 64
        || !cli
            .expected_sha256
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(io::Error::other("invalid selected continuation digest"));
    }
    let checkpoint: CheckpointReceipt =
        serde_json::from_slice(&read_bounded_regular(&cli.predecessor, 4096)?)
            .map_err(io::Error::other)?;
    checkpoint.validate_metadata().map_err(io::Error::other)?;
    let expected: SupplementalTimerReceipt =
        serde_json::from_slice(&read_bounded_regular(&cli.previous_receipt, 4096)?)
            .map_err(io::Error::other)?;
    expected.validate_metadata().map_err(io::Error::other)?;
    let scope = read_observation_scope(&cli.scope)?;
    let previous = CapturedSupplementalTimers::decode_verified(
        &read_bounded_regular(&cli.previous, CapturedSupplementalTimers::MAX_DURABLE_BYTES)?,
        &expected,
        &scope,
    )
    .map_err(io::Error::other)?;
    let opening = ContinuedTimerOpening {
        checkpoint: &checkpoint,
        expected: &expected,
        previous: &previous,
        scope: &scope,
    };
    let capture = ContinuedTimerCapture::decode_verified(
        &read_bounded_regular(&cli.capture, ContinuedTimerCapture::MAX_DURABLE_BYTES)?,
        &cli.expected_sha256,
        &opening,
    )
    .map_err(io::Error::other)?;
    capture
        .retain_new(&cli.output, &opening)
        .map_err(io::Error::other)?;
    Ok(())
}

fn main() -> io::Result<()> {
    retain(Cli::parse())
}
