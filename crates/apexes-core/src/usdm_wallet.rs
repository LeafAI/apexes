//! Read-only, product-specific authenticated USD-M wallet evidence.
//! Neither the venue's reported available balance nor maximum withdrawal is
//! the amount a strategy may spend. Never combine these amounts with Spot.
use crate::{FuturesFeeSchedule, Instrument};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use std::collections::HashMap;

const MAX_ASSETS: usize = 128;
pub const USDM_WALLET_MAX_AGE: TimeDelta = TimeDelta::seconds(30);
pub const USDM_WALLET_MAX_REQUEST: TimeDelta = TimeDelta::seconds(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UsdmWalletBalance {
    pub wallet: Decimal,
    pub cross_wallet: Decimal,
    pub cross_unrealized_pnl: Decimal,
    pub available: Decimal,
    pub max_withdraw: Decimal,
    /// Venue-reported asset eligibility in multi-assets mode, not order authority.
    pub margin_available: bool,
    /// Venue-reported last asset update, not the age of this REST response.
    /// The wire value zero is an absent update timestamp.
    pub updated_at: Option<DateTime<Utc>>,
}

impl UsdmWalletBalance {
    fn valid_at(self, received_at: DateTime<Utc>) -> bool {
        // Signed wallet/PnL/available values may express liabilities or loss.
        // Do not normalize those values to zero or infer an arithmetic relation
        // among independently reported account fields.
        self.max_withdraw >= Decimal::ZERO
            && self
                .updated_at
                .is_none_or(|at| at <= received_at && at.timestamp_millis() > 0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsdmWalletSnapshot {
    requested_at: DateTime<Utc>,
    received_at: DateTime<Utc>,
    balances: HashMap<String, UsdmWalletBalance>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsdmWalletObservation {
    instrument: Instrument,
    requested_at: DateTime<Utc>,
    received_at: DateTime<Utc>,
    balance: UsdmWalletBalance,
}

fn asset(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 24
        && name
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

fn fresh(requested_at: DateTime<Utc>, received_at: DateTime<Utc>, now: DateTime<Utc>) -> bool {
    requested_at <= received_at
        && received_at <= now
        && received_at - requested_at <= USDM_WALLET_MAX_REQUEST
        && now - requested_at <= USDM_WALLET_MAX_AGE
}

impl UsdmWalletSnapshot {
    pub fn new(
        requested_at: DateTime<Utc>,
        received_at: DateTime<Utc>,
        balances: impl IntoIterator<Item = (String, UsdmWalletBalance)>,
    ) -> Option<Self> {
        if !fresh(requested_at, received_at, received_at) {
            return None;
        }
        let mut selected = HashMap::new();
        for (name, balance) in balances {
            if !asset(&name)
                || !balance.valid_at(received_at)
                || selected.len() >= MAX_ASSETS
                || selected.insert(name, balance).is_some()
            {
                return None;
            }
        }
        if selected.is_empty() {
            return None;
        }
        Some(Self {
            requested_at,
            received_at,
            balances: selected,
        })
    }

    pub fn observation(
        &self,
        instrument: &Instrument,
        now: DateTime<Utc>,
    ) -> Option<UsdmWalletObservation> {
        if !FuturesFeeSchedule::supports(instrument)
            || !fresh(self.requested_at, self.received_at, now)
        {
            return None;
        }
        let quote = instrument.quote_currency.as_deref()?;
        let balance = *self.balances.get(quote)?;
        Some(UsdmWalletObservation {
            instrument: instrument.clone(),
            requested_at: self.requested_at,
            received_at: self.received_at,
            balance,
        })
    }
}

impl UsdmWalletObservation {
    pub fn instrument(&self) -> &Instrument {
        &self.instrument
    }

    pub fn quote_currency(&self) -> &str {
        self.instrument
            .quote_currency
            .as_deref()
            .unwrap_or_default()
    }

    pub fn requested_at(&self) -> DateTime<Utc> {
        self.requested_at
    }

    pub fn received_at(&self) -> DateTime<Utc> {
        self.received_at
    }

    pub fn balance(&self) -> UsdmWalletBalance {
        self.balance
    }

    pub fn matches_at(&self, instrument: &Instrument, now: DateTime<Utc>) -> bool {
        &self.instrument == instrument
            && FuturesFeeSchedule::supports(instrument)
            && fresh(self.requested_at, self.received_at, now)
            && self.balance.valid_at(self.received_at)
    }
}

#[cfg(test)]
mod tests;
