//! Offline JSON-in / JSON-out calibration. Never writes execution settings.
use apexes_backtest::queue_calibration::{
    calibrate_queue, encode_calibration_report, read_calibration_input,
};
use std::io::{self, Write};

fn run() -> Result<(), &'static str> {
    let mut args = std::env::args_os().skip(1);
    let path = args
        .next()
        .ok_or("usage: queue-calibrate <observations.json>")?;
    if args.next().is_some() {
        return Err("usage: queue-calibrate <observations.json>");
    }
    // Refuse obvious special-file inputs before opening, and verify the
    // opened descriptor too. This is not an adversarial filesystem pin.
    if !std::fs::metadata(&path).is_ok_and(|meta| meta.is_file()) {
        return Err("calibration input must be a regular file");
    }
    let file = std::fs::File::open(path).map_err(|_| "calibration input open failed")?;
    if !file.metadata().is_ok_and(|meta| meta.is_file()) {
        return Err("calibration input must be a regular file");
    }
    let input = read_calibration_input(file).map_err(|_| "calibration input refused")?;
    let report = calibrate_queue(&input).map_err(|_| "calibration evidence refused")?;
    let output = encode_calibration_report(&report).map_err(|_| "calibration report refused")?;
    io::stdout()
        .lock()
        .write_all(&output)
        .map_err(|_| "calibration output failed")
}

fn main() -> std::process::ExitCode {
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(reason) => {
            eprintln!("{reason}");
            std::process::ExitCode::FAILURE
        }
    }
}
