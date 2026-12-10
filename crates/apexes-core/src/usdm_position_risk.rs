//! Fresh, exact-instrument USD-M position-risk response evidence.
//! Distinct from the local strategy ledger, and never trading authority.
use crate::{FuturesFeeSchedule, Instrument, MarginMode};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;

pub const USDM_POSITION_RISK_MAX_AGE: TimeDelta = TimeDelta::seconds(30);
pub const USDM_POSITION_RISK_MAX_REQUEST: TimeDelta = TimeDelta::seconds(5);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsdmPositionRiskRow {
    pub symbol: String,
    /// Venue-reported signed base quantity for this exact row (net or one hedge leg).
    pub signed_quantity: Decimal,
    pub entry_price: Decimal,
    pub break_even_price: Decimal,
    pub mark_price: Decimal,
    pub signed_notional: Decimal,
    pub unrealized_pnl: Decimal,
    pub liquidation_price: Decimal,
    pub leverage: Decimal,
    pub margin_mode: MarginMode,
    pub isolated_margin: Decimal,
    pub isolated_wallet: Decimal,
    /// Venue update time, not response time or a publication guarantee.
    pub updated_at: Option<DateTime<Utc>>,
}

/// Position modes are deliberately not interchangeable. Hedge observations
/// contain two distinct, explicitly returned sides, never an inferred net.
#[derive(Debug, Clone, PartialEq, Eq)]
enum PositionRows {
    OneWay(Box<UsdmPositionRiskRow>),
    Hedge {
        long: Box<UsdmPositionRiskRow>,
        short: Box<UsdmPositionRiskRow>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsdmPositionRiskObservation {
    instrument: Instrument,
    requested_at: DateTime<Utc>,
    received_at: DateTime<Utc>,
    rows: PositionRows,
}

impl UsdmPositionRiskObservation {
    pub fn supports(instrument: &Instrument) -> bool {
        FuturesFeeSchedule::supports(instrument)
            && instrument.tick_size > Decimal::ZERO
            && instrument.lot_size > Decimal::ZERO
    }

    /// Constructor for a named, explicitly one-way venue row already
    /// decoded by the product-specific transport. A missing row cannot be
    /// substituted by a fabricated zero position.
    pub fn new(
        instrument: &Instrument,
        requested_at: DateTime<Utc>,
        received_at: DateTime<Utc>,
        row: UsdmPositionRiskRow,
    ) -> Option<Self> {
        let value = Self {
            instrument: instrument.clone(),
            requested_at,
            received_at,
            rows: PositionRows::OneWay(Box::new(row)),
        };
        value.matches_at(instrument, received_at).then_some(value)
    }

    /// Both named LONG/SHORT rows must originate from the same exact
    /// symbol-scoped response and acquisition window. Preserve each side's
    /// risk fields independently; no net quantity or synthetic flat leg.
    pub fn new_hedge(
        instrument: &Instrument,
        requested_at: DateTime<Utc>,
        received_at: DateTime<Utc>,
        long: UsdmPositionRiskRow,
        short: UsdmPositionRiskRow,
    ) -> Option<Self> {
        let value = Self {
            instrument: instrument.clone(),
            requested_at,
            received_at,
            rows: PositionRows::Hedge {
                long: Box::new(long),
                short: Box::new(short),
            },
        };
        value.matches_at(instrument, received_at).then_some(value)
    }

    pub fn instrument(&self) -> &Instrument {
        &self.instrument
    }
    pub fn requested_at(&self) -> DateTime<Utc> {
        self.requested_at
    }
    pub fn received_at(&self) -> DateTime<Utc> {
        self.received_at
    }
    /// The one-way projection is unavailable in hedge mode.
    pub fn row(&self) -> Option<&UsdmPositionRiskRow> {
        match &self.rows {
            PositionRows::OneWay(row) => Some(row),
            PositionRows::Hedge { .. } => None,
        }
    }

    /// Venue-reported long and short rows, in that order.
    pub fn hedge_rows(&self) -> Option<(&UsdmPositionRiskRow, &UsdmPositionRiskRow)> {
        match &self.rows {
            PositionRows::OneWay(_) => None,
            PositionRows::Hedge { long, short } => Some((long, short)),
        }
    }

    pub fn matches_at(&self, instrument: &Instrument, now: DateTime<Utc>) -> bool {
        if &self.instrument != instrument
            || !Self::supports(instrument)
            || self.requested_at > self.received_at
            || self.received_at > now
            || self.received_at - self.requested_at > USDM_POSITION_RISK_MAX_REQUEST
            || now - self.requested_at > USDM_POSITION_RISK_MAX_AGE
        {
            return false;
        }
        match &self.rows {
            PositionRows::OneWay(row) => self.valid_row(row, instrument),
            PositionRows::Hedge { long, short } => {
                long.signed_quantity >= Decimal::ZERO
                    && short.signed_quantity <= Decimal::ZERO
                    && self.valid_row(long, instrument)
                    && self.valid_row(short, instrument)
            }
        }
    }

    fn valid_row(&self, row: &UsdmPositionRiskRow, instrument: &Instrument) -> bool {
        if row.symbol != instrument.symbol
            || row
                .updated_at
                .is_some_and(|at| at.timestamp_millis() <= 0 || at > self.received_at)
            || row.leverage <= Decimal::ZERO
            || row.leverage.fract() != Decimal::ZERO
            || [
                row.entry_price,
                row.break_even_price,
                row.mark_price,
                row.liquidation_price,
                row.isolated_margin,
                row.isolated_wallet,
            ]
            .iter()
            .any(|v| *v < Decimal::ZERO)
        {
            return false;
        }
        if row.signed_quantity.is_zero() {
            return row.signed_notional.is_zero()
                && row.unrealized_pnl.is_zero()
                && row.entry_price.is_zero()
                && row.break_even_price.is_zero();
        }
        row.entry_price > Decimal::ZERO
            && row.mark_price > Decimal::ZERO
            && !row.signed_notional.is_zero()
            && row.signed_notional.is_sign_negative() == row.signed_quantity.is_sign_negative()
    }
}

#[cfg(test)]
mod tests;
