use std::path::PathBuf;

use apexes_research::ResearchStore;
use apexes_ui::backtest_report::{ReportApp, ReportModel};
use clap::Parser;

#[derive(Parser)]
#[command(about = "Inspect retained research results without executing strategies")]
struct Args {
    #[arg(long)]
    store: PathBuf,
    #[arg(long)]
    result: String,
    #[arg(long)]
    compare: Option<String>,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let store = ResearchStore::open(args.store)?;
    let primary = ReportModel::load(&store, &args.result)?;
    let comparison = args
        .compare
        .as_deref()
        .map(|id| ReportModel::load(&store, id))
        .transpose()?;
    let app = ReportApp::new(primary, comparison)?;
    eframe::run_native(
        "Apexes — Backtest report",
        eframe::NativeOptions::default(),
        Box::new(move |_cc| Ok(Box::new(app))),
    )?;
    Ok(())
}
