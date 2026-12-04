//! Read-only interactive reports from exact retained experiment receipts.
//! Receipt inspection is not execution verification or deployment approval.

mod model;
mod projection;
mod view;

pub use model::{FillAttribution, FillWindow, ReportError, ReportModel, TradeRow};
pub use projection::{
    FILL_PAGE_SIZE, FillFilter, FillSelection, PLOT_POINT_LIMIT, PlotProjection, PlotSeries,
    SampleRange,
};
pub use view::ReportApp;
