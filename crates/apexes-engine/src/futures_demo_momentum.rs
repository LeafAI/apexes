//! Public-only causal V7 decision diagnostics. No account or order authority.
//! A candidate is an observation, not an OrderIntent or fill.
use apexes_gateway_binance::{
    futures_demo_account::dispatch::{DemoDispatchSession, DemoV7OpeningPreview},
    futures_demo_rules::DemoMarketPrices,
};
use apexes_market_data::futures_demo_history::{
    BAR_MS, DemoMarkHistory, FundingObservation, WARMUP_BARS,
};
use apexes_strategy::demo_momentum::{Bar, MarkMomentum, completed_mark_momentum};
use chrono::Utc;
use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde::Serialize;

const DAY_MS: i64 = 86_400_000;
const ENTRY_WINDOW_MS: i64 = 30_000;
const MAX_PRICE_AGE_MS: i64 = 2_000;
const MAX_FUNDING: Decimal = Decimal::from_parts(2, 0, 0, false, 4);
const DEVIATION: Decimal = Decimal::from_parts(1, 0, 0, false, 2);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct PricePoint {
    pub(crate) price: Decimal,
    pub(crate) event_ms: i64,
    pub(crate) observed_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct PublicPriceFrame {
    pub(crate) trade: PricePoint,
    pub(crate) mark: PricePoint,
    pub(crate) bid: PricePoint,
    pub(crate) ask: PricePoint,
    pub(crate) decision_ms: i64,
}

impl PublicPriceFrame {
    pub(crate) fn valid_at(self, boundary: i64, history_observed: i64) -> bool {
        let now = self.decision_ms;
        let points = [self.trade, self.mark, self.bid, self.ask];
        self.bid.price < self.ask.price
            && points.into_iter().all(|p| {
                p.price > Decimal::ZERO
                    && p.event_ms >= boundary
                    && p.event_ms <= p.observed_ms
                    && p.observed_ms >= history_observed
                    && p.observed_ms <= now
                    && now.saturating_sub(p.event_ms) <= MAX_PRICE_AGE_MS
            })
    }

    fn within_deviation(self) -> bool {
        [self.trade, self.bid, self.ask].into_iter().all(|p| {
            p.price
                .checked_sub(self.mark.price)
                .and_then(|v| v.abs().checked_div(self.mark.price))
                .is_some_and(|v| v <= DEVIATION)
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionStatus {
    HistoryUnavailable,
    OutsideDailyWindow,
    PriceFrameUnavailable,
    InsufficientWarmup,
    NoMomentum,
    FundingUnavailable,
    FundingAdverse,
    PriceDeviation,
    DirectionalCandidate,
}

#[derive(Debug, Serialize)]
pub struct DecisionReport {
    pub product: &'static str,
    pub symbol: String,
    pub boundary_ms: i64,
    pub history_observed_ms: i64,
    pub decision_ms: i64,
    pub missing_bars: usize,
    pub momentum: Option<MarkMomentum>,
    pub funding: Option<FundingObservation>,
    pub prices: PublicPriceFrame,
    pub status: DecisionStatus,
    pub candidate_direction: Option<i8>,
    pub live_execution_authorized: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum DecisionError {
    #[error("invalid mark history arithmetic")]
    Arithmetic,
    #[error("native mark momentum rejected: {0}")]
    Kernel(#[from] apexes_strategy::demo_momentum::ReplayError),
}

struct DecisionInputs {
    boundary: i64,
    observed: i64,
    momentum: Option<MarkMomentum>,
    funding: Option<FundingObservation>,
    prices: PublicPriceFrame,
}

fn classify(input: &DecisionInputs) -> (DecisionStatus, Option<i8>) {
    use DecisionStatus::*;
    let now = input.prices.decision_ms;
    let boundary = input.boundary;
    // Never backdate a decision to midnight. The short post-close window
    // is an explicit diagnostic convention, not the replay's opening fill.
    if boundary <= 0
        || boundary % BAR_MS != 0
        || now < input.observed
        || input.observed < boundary
        || now < boundary
        || now.saturating_sub(boundary) >= BAR_MS
        || input.momentum.is_some_and(|m| m.boundary_ms != boundary)
    {
        return (HistoryUnavailable, None);
    }
    if boundary % DAY_MS != 0 || now.saturating_sub(boundary) > ENTRY_WINDOW_MS {
        return (OutsideDailyWindow, None);
    }
    if !input.prices.valid_at(boundary, input.observed) {
        return (PriceFrameUnavailable, None);
    }
    let Some(momentum) = input.momentum.filter(|m| m.contiguous_bars >= WARMUP_BARS) else {
        return (InsufficientWarmup, None);
    };
    let Some(direction) = momentum.direction() else {
        return (NoMomentum, None);
    };
    let Some(funding) = input.funding.filter(|f| {
        f.settlement.time_ms < boundary
            && f.observed_at_ms < now
            && now.saturating_sub(f.settlement.time_ms) <= 28_860_000
    }) else {
        return (FundingUnavailable, None);
    };
    if Decimal::from(direction) * funding.settlement.rate > MAX_FUNDING {
        return (FundingAdverse, None);
    }
    if !input.prices.within_deviation() {
        return (PriceDeviation, None);
    }
    (DirectionalCandidate, Some(direction))
}

/// The trusted history type has no public constructor or deserializer.
/// The price frame is constructed by the exact public demo admission pump.
/// This bridge deliberately cannot construct an order.
pub fn evaluate(
    history: &DemoMarkHistory,
    prices: PublicPriceFrame,
) -> Result<DecisionReport, DecisionError> {
    let float = |v: Decimal| v.to_f64().ok_or(DecisionError::Arithmetic);
    let bars = history
        .bars()
        .map(|b| {
            Ok(Bar {
                open_ms: b.open_ms,
                open: float(b.open)?,
                high: float(b.high)?,
                low: float(b.low)?,
                close: float(b.close)?,
            })
        })
        .collect::<Result<Vec<_>, DecisionError>>()?;
    let boundary = history.end_exclusive_ms();
    let observed = history.observed_at_ms();
    let momentum = completed_mark_momentum(history.start_ms(), boundary, &bars)?;
    let funding = history.settled_before_boundary(boundary, prices.decision_ms);
    let inputs = DecisionInputs {
        boundary,
        observed,
        momentum,
        funding,
        prices,
    };
    let (status, candidate_direction) = classify(&inputs);
    Ok(DecisionReport {
        product: "binance-usdm-demo",
        symbol: history.symbol().to_owned(),
        boundary_ms: boundary,
        history_observed_ms: observed,
        decision_ms: prices.decision_ms,
        missing_bars: history.missing_bars(),
        momentum,
        funding,
        prices,
        status,
        candidate_direction,
        live_execution_authorized: false,
    })
}

#[derive(Debug, Serialize)]
pub struct OpeningDiagnostic {
    pub decision: DecisionReport,
    pub sizing: Option<DemoV7OpeningPreview>,
    pub refusal: Option<String>,
    pub live_execution_authorized: bool,
}

fn diagnostic_prices(
    history: &DemoMarkHistory,
    frame: PublicPriceFrame,
) -> Option<DemoMarketPrices> {
    // Use the original Decimal candle, not the f64 indicator reference.
    let last = history.bars().last()?;
    if last.open_ms.checked_add(BAR_MS)? != history.end_exclusive_ms() {
        return None;
    }
    Some(DemoMarketPrices {
        reference_close: last.close,
        mark: frame.mark.price,
        trade: frame.trade.price,
        bid: frame.bid.price,
        ask: frame.ask.price,
    })
}

fn preview_frame_current(
    frame: PublicPriceFrame,
    boundary: i64,
    history_observed_ms: i64,
    now: i64,
) -> bool {
    now >= frame.decision_ms
        && boundary > 0
        && boundary % DAY_MS == 0
        && now >= boundary
        && now.saturating_sub(boundary) <= ENTRY_WINDOW_MS
        && PublicPriceFrame {
            decision_ms: now,
            ..frame
        }
        .valid_at(boundary, history_observed_ms)
}

/// Evaluate a causal public frame against an already-owned quiet demo
/// session. This is deliberately not called by the run loop and cannot
/// register a strategy or construct an OrderIntent. In particular, an
/// account observation missing at this seam is not fetched or inferred.
pub fn evaluate_opening_diagnostic(
    history: &DemoMarkHistory,
    frame: PublicPriceFrame,
    session: &DemoDispatchSession,
) -> Result<OpeningDiagnostic, DecisionError> {
    let decision = evaluate(history, frame)?;
    let mut report = OpeningDiagnostic {
        decision,
        sizing: None,
        refusal: None,
        live_execution_authorized: false,
    };
    if report.decision.status != DecisionStatus::DirectionalCandidate {
        return Ok(report);
    }
    // Revalidate the captured prices against actual time before consulting
    // account state. A cached diagnostic cannot be revived by resetting its
    // decision timestamp, nor can a previous daily boundary be reopened.
    let now = Utc::now().timestamp_millis();
    let boundary = history.end_exclusive_ms();
    if !preview_frame_current(frame, boundary, history.observed_at_ms(), now)
        || history.settled_before_boundary(boundary, now) != report.decision.funding
    {
        report.refusal = Some("decision_expired".into());
        return Ok(report);
    }
    let Some(prices) = diagnostic_prices(history, frame) else {
        report.refusal = Some("reference_unavailable".into());
        return Ok(report);
    };
    match session.strategy_v7_opening_preview(prices) {
        Ok(preview) => {
            if preview.evaluated_at_ms < now
                || !preview_frame_current(
                    frame,
                    boundary,
                    history.observed_at_ms(),
                    preview.evaluated_at_ms,
                )
                || history.settled_before_boundary(boundary, preview.evaluated_at_ms)
                    != report.decision.funding
            {
                report.refusal = Some("decision_expired".into());
            } else {
                report.sizing = Some(preview);
            }
        }
        Err(error) => report.refusal = Some(error.to_string()),
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_market_data::futures_demo_history::SettledFunding;
    use rust_decimal_macros::dec;
    const MIDNIGHT: i64 = 1_800_000_000_000 / DAY_MS * DAY_MS;
    fn input() -> DecisionInputs {
        let point = |price| PricePoint {
            price,
            event_ms: MIDNIGHT + 4_500,
            observed_ms: MIDNIGHT + 4_800,
        };
        DecisionInputs {
            boundary: MIDNIGHT,
            observed: MIDNIGHT + 4_000,
            momentum: Some(MarkMomentum {
                boundary_ms: MIDNIGHT,
                contiguous_bars: WARMUP_BARS,
                reference_close: 50_000.0,
                atr14: 100.0,
                ema192: 49_000.0,
                return_3d: Some(0.005),
                return_7d: Some(0.01),
                return_28d: Some(0.02),
            }),
            funding: Some(FundingObservation {
                settlement: SettledFunding {
                    time_ms: MIDNIGHT - 28_800_000,
                    rate: dec!(0.0002),
                    mark_price: dec!(50000),
                },
                observed_at_ms: MIDNIGHT + 4_000,
            }),
            prices: PublicPriceFrame {
                trade: point(dec!(50000)),
                mark: point(dec!(50000)),
                bid: point(dec!(49999)),
                ask: point(dec!(50001)),
                decision_ms: MIDNIGHT + 5_000,
            },
        }
    }

    #[test]
    fn diagnostic_does_not_revive_expired_candidate_or_move_its_boundary() {
        let x = input();
        assert!(preview_frame_current(
            x.prices,
            MIDNIGHT,
            x.observed,
            MIDNIGHT + 6_500
        ));
        for now in [
            MIDNIGHT + 4_999,
            MIDNIGHT + 6_501,
            MIDNIGHT + ENTRY_WINDOW_MS + 1,
        ] {
            assert!(!preview_frame_current(x.prices, MIDNIGHT, x.observed, now));
        }
        assert!(!preview_frame_current(
            x.prices,
            MIDNIGHT - BAR_MS,
            x.observed,
            MIDNIGHT + 5_000
        ));
        assert!(!preview_frame_current(
            x.prices,
            MIDNIGHT,
            MIDNIGHT + 4_801,
            MIDNIGHT + 5_000
        ));
        let mut late = x.prices;
        let point = PricePoint {
            event_ms: MIDNIGHT + ENTRY_WINDOW_MS - 500,
            observed_ms: MIDNIGHT + ENTRY_WINDOW_MS - 200,
            ..late.trade
        };
        late.trade = point;
        late.mark = point;
        late.bid = PricePoint {
            price: dec!(49999),
            ..point
        };
        late.ask = PricePoint {
            price: dec!(50001),
            ..point
        };
        late.decision_ms = MIDNIGHT + ENTRY_WINDOW_MS;
        assert!(preview_frame_current(
            late,
            MIDNIGHT,
            x.observed,
            late.decision_ms
        ));
        assert!(!preview_frame_current(
            late,
            MIDNIGHT,
            x.observed,
            late.decision_ms + 1
        ));
    }

    #[test]
    fn causal_midnight_candidate_is_not_retroactive() {
        let mut x = input();
        assert_eq!(
            classify(&x),
            (DecisionStatus::DirectionalCandidate, Some(1))
        );
        x.prices.decision_ms = MIDNIGHT;
        assert_eq!(classify(&x).0, DecisionStatus::HistoryUnavailable);
        x.prices.decision_ms = MIDNIGHT + ENTRY_WINDOW_MS + 1;
        assert_eq!(classify(&x).0, DecisionStatus::OutsideDailyWindow);
    }

    #[test]
    fn non_daily_boundary_never_opens() {
        let mut x = input();
        x.boundary += BAR_MS;
        x.observed += BAR_MS;
        x.prices.decision_ms += BAR_MS;
        x.momentum.as_mut().unwrap().boundary_ms += BAR_MS;
        assert_eq!(classify(&x).0, DecisionStatus::OutsideDailyWindow);
    }

    #[test]
    fn missing_or_stale_history_refuses() {
        let mut x = input();
        x.momentum = None;
        assert_eq!(classify(&x).0, DecisionStatus::InsufficientWarmup);
        let mut x = input();
        x.momentum.as_mut().unwrap().contiguous_bars -= 1;
        assert_eq!(classify(&x).0, DecisionStatus::InsufficientWarmup);
        x.prices.decision_ms += BAR_MS;
        assert_eq!(classify(&x).0, DecisionStatus::HistoryUnavailable);
    }

    #[test]
    fn rejects_stale_cross_boundary_future_and_pre_history_prices() {
        for point in [
            PricePoint {
                event_ms: MIDNIGHT - 1,
                ..input().prices.trade
            },
            PricePoint {
                event_ms: MIDNIGHT + 2_999,
                ..input().prices.trade
            },
            PricePoint {
                observed_ms: MIDNIGHT + 3_999,
                ..input().prices.trade
            },
            PricePoint {
                observed_ms: MIDNIGHT + 5_001,
                ..input().prices.trade
            },
            PricePoint {
                event_ms: MIDNIGHT + 4_801,
                ..input().prices.trade
            },
        ] {
            let mut x = input();
            x.prices.trade = point;
            assert_eq!(classify(&x).0, DecisionStatus::PriceFrameUnavailable);
        }
        let mut x = input();
        x.prices.bid.price = x.prices.ask.price;
        assert_eq!(classify(&x).0, DecisionStatus::PriceFrameUnavailable);
    }

    #[test]
    fn settlement_must_precede_boundary_and_observation_precede_decision() {
        let mut x = input();
        x.funding.as_mut().unwrap().settlement.time_ms = MIDNIGHT;
        assert_eq!(classify(&x).0, DecisionStatus::FundingUnavailable);
        x = input();
        x.funding.as_mut().unwrap().observed_at_ms = x.prices.decision_ms;
        assert_eq!(classify(&x).0, DecisionStatus::FundingUnavailable);
        x = input();
        x.funding.as_mut().unwrap().settlement.time_ms -= 60_000;
        assert_eq!(classify(&x).0, DecisionStatus::FundingUnavailable);
    }

    #[test]
    fn signed_funding_and_both_quote_sides_are_guarded() {
        let mut x = input();
        x.funding.as_mut().unwrap().settlement.rate = dec!(0.00020001);
        assert_eq!(classify(&x).0, DecisionStatus::FundingAdverse);
        x.momentum.as_mut().unwrap().return_7d = Some(-0.01);
        x.momentum.as_mut().unwrap().return_28d = Some(-0.02);
        x.momentum.as_mut().unwrap().ema192 = 51_000.0;
        assert_eq!(
            classify(&x),
            (DecisionStatus::DirectionalCandidate, Some(-1))
        );
        x.prices.ask.price = dec!(50500.01);
        assert_eq!(classify(&x).0, DecisionStatus::PriceDeviation);
        x.prices.ask.price = dec!(50500);
        assert_eq!(classify(&x).0, DecisionStatus::DirectionalCandidate);
        x.prices.bid.price = dec!(49499.99);
        assert_eq!(classify(&x).0, DecisionStatus::PriceDeviation);
    }

    #[test]
    fn no_momentum_is_a_normal_skip() {
        let mut x = input();
        x.momentum.as_mut().unwrap().return_7d = Some(0.009);
        assert_eq!(classify(&x), (DecisionStatus::NoMomentum, None));
    }
}
