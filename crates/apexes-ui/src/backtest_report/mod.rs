//! Read-only interactive reports from exact retained experiment receipts.
//! Receipt inspection is not execution verification or deployment approval.

mod model;
mod view;

pub use model::{FillAttribution, FillWindow, ReportError, ReportModel, TradeRow};
pub use view::ReportApp;
