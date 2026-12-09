//! Fresh, exact-instrument one-way USD-M position-risk response evidence.
//! Distinct from the local strategy ledger, and never trading authority.
use crate::{FuturesFeeSchedule, Instrument, MarginMode};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;

pub const USDM_POSITION_RISK_MAX_AGE: TimeDelta = TimeDelta::seconds(30);
pub const USDM_POSITION_RISK_MAX_REQUEST: TimeDelta = TimeDelta::seconds(5);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsdmPositionRiskRow {
    pub symbol: String,
    /// Venue-reported net signed base quantity; no hedge-side projection.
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsdmPositionRiskObservation {
    instrument: Instrument,
    requested_at: DateTime<Utc>,
    received_at: DateTime<Utc>,
    row: UsdmPositionRiskRow,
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
            row,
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
    pub fn row(&self) -> &UsdmPositionRiskRow {
        &self.row
    }

    pub fn matches_at(&self, instrument: &Instrument, now: DateTime<Utc>) -> bool {
        if &self.instrument != instrument
            || !Self::supports(instrument)
            || self.row.symbol != instrument.symbol
            || self.requested_at > self.received_at
            || self.received_at > now
            || self.received_at - self.requested_at > USDM_POSITION_RISK_MAX_REQUEST
            || now - self.requested_at > USDM_POSITION_RISK_MAX_AGE
        {
            return false;
        }
        let row = &self.row;
        if row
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
