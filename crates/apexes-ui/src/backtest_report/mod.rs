//! Read-only interactive reports from exact retained experiment receipts.
//! Receipt inspection is not execution verification or deployment approval.

mod benchmark_view;
mod breakdown;
mod episodes;
mod model;
mod period;
mod projection;
mod view;

pub use breakdown::{BREAKDOWN_PAGE_SIZE, FillBreakdown, FillGroup, GroupFee};
pub use episodes::{DrawdownEpisode, DrawdownEpisodes, EPISODE_PAGE_SIZE, EpisodeFilter};
pub use model::{
    FillAttribution, FillWindow, ReportError, ReportLoadProfile, ReportModel, TradeRow,
};
pub use period::{EquityPoint, LocalDrawdown, PeriodSummary};
pub use projection::{
    FILL_PAGE_SIZE, FillFilter, FillSelection, PLOT_POINT_LIMIT, PlotProjection, PlotSeries,
    SampleRange, TRADE_ACTIVITY_BUCKET_LIMIT, TradeActivityProjection,
};
pub use view::ReportApp;
