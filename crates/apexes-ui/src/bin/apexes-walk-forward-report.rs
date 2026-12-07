use std::path::PathBuf;

use apexes_research::ResearchStore;
use apexes_ui::validation_report::{ValidationReportApp, ValidationReportModel};
use clap::Parser;

#[derive(Parser)]
#[command(
    about = "Inspect an immutable walk-forward validation receipt without executing strategies"
)]
struct Args {
    #[arg(long)]
    store: PathBuf,
    #[arg(long)]
    validation: String,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let store = ResearchStore::open(args.store)?;
    let model = ValidationReportModel::load(&store, &args.validation)?;
    let app = ValidationReportApp::new(model);
    eframe::run_native(
        "Apexes — Walk-forward validation report",
        eframe::NativeOptions::default(),
        Box::new(move |_cc| Ok(Box::new(app))),
    )?;
    Ok(())
}
