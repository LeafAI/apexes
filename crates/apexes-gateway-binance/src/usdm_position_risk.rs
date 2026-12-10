//! Strict scoped response from the authenticated v2 position-risk route.
use super::wallet_wire::{Object, amount};
use apexes_core::{Instrument, MarginMode, UsdmPositionRiskObservation, UsdmPositionRiskRow};
use chrono::{DateTime, Utc};
use serde::Deserialize;

const MAX_RESPONSE_BYTES: usize = 64 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WirePosition {
    symbol: String,
    position_side: String,
    position_amt: String,
    entry_price: String,
    break_even_price: String,
    mark_price: String,
    notional: String,
    #[serde(rename = "unRealizedProfit")]
    unrealized_profit: String,
    liquidation_price: String,
    leverage: String,
    margin_type: String,
    isolated_margin: String,
    isolated_wallet: String,
    update_time: i64,
}

impl WirePosition {
    fn into_row(self) -> Option<UsdmPositionRiskRow> {
        if self.position_side != "BOTH" {
            return None;
        }
        let margin_mode = match self.margin_type.as_str() {
            "cross" => MarginMode::Cross,
            "isolated" => MarginMode::Isolated,
            _ => return None,
        };
        let updated_at = match self.update_time {
            0 => None,
            n if n > 0 => Some(DateTime::from_timestamp_millis(n)?),
            _ => return None,
        };
        Some(UsdmPositionRiskRow {
            symbol: self.symbol,
            signed_quantity: amount(&self.position_amt)?,
            entry_price: amount(&self.entry_price)?,
            break_even_price: amount(&self.break_even_price)?,
            mark_price: amount(&self.mark_price)?,
            signed_notional: amount(&self.notional)?,
            unrealized_pnl: amount(&self.unrealized_profit)?,
            liquidation_price: amount(&self.liquidation_price)?,
            leverage: amount(&self.leverage)?,
            margin_mode,
            isolated_margin: amount(&self.isolated_margin)?,
            isolated_wallet: amount(&self.isolated_wallet)?,
            updated_at,
        })
    }
}

// These bounded messages intentionally contain no response bytes, account
// identifiers or amounts. A caller can safely distinguish shape, scope,
// position mode and value failures without printing an authenticated payload.
pub(super) fn parse_observation(
    raw: &str,
    instrument: &Instrument,
    requested_at: DateTime<Utc>,
    received_at: DateTime<Utc>,
) -> Result<UsdmPositionRiskObservation, &'static str> {
    if raw.len() > MAX_RESPONSE_BYTES {
        return Err("USD-M position risk payload capacity exceeded");
    }
    let rows: Vec<Object<WirePosition>> =
        serde_json::from_str(raw).map_err(|_| "invalid USD-M position risk wire shape")?;
    if rows.is_empty() {
        return Err("USD-M position risk selected row absent");
    }
    if rows.iter().any(|row| row.0.symbol != instrument.symbol) {
        return Err("USD-M position risk symbol mismatch");
    }
    if rows
        .iter()
        .any(|row| matches!(row.0.position_side.as_str(), "LONG" | "SHORT"))
    {
        return Err("USD-M position risk hedge mode unsupported");
    }
    // Never collapse multiple or missing rows into a synthetic flat or net
    // position. Even equal duplicate BOTH rows are ambiguous evidence.
    let [row]: [Object<WirePosition>; 1] = rows
        .try_into()
        .map_err(|_| "USD-M position risk duplicate rows")?;
    if row.0.position_side != "BOTH" {
        return Err("USD-M position risk position mode unsupported");
    }
    let row = row
        .0
        .into_row()
        .ok_or("invalid USD-M position risk wire fields")?;
    UsdmPositionRiskObservation::new(instrument, requested_at, received_at, row)
        .ok_or("invalid or stale authenticated USD-M position risk observation")
}

#[cfg(test)]
#[path = "usdm_position_risk/tests.rs"]
mod tests;
