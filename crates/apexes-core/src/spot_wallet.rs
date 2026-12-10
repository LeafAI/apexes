//! Authenticated Spot account wallet observations, not strategy allocation.
use crate::{AssetClass, Instrument, Venue};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use std::collections::HashMap;

const MAX_ASSETS: usize = 4096;
pub const SPOT_WALLET_MAX_AGE: TimeDelta = TimeDelta::seconds(30);
const MAX_REQUEST_AGE: TimeDelta = TimeDelta::seconds(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpotWalletBalance {
    pub free: Decimal,
    pub locked: Decimal,
}

impl SpotWalletBalance {
    /// Exact total of the two independently reported nonnegative amounts.
    /// Decimal checked_add may silently discard nonzero low-order digits.
    /// Align normalized mantissas, sum without rounding, then normalize the
    /// result. A nonrepresentable total is unknown, never a rounded wallet.
    pub fn total(self) -> Option<Decimal> {
        const MAX_MANTISSA: u128 = (1u128 << 96) - 1;
        let free = self.free.normalize();
        let locked = self.locked.normalize();
        let mut scale = free.scale().max(locked.scale());
        let align = |value: Decimal| {
            u128::try_from(value.mantissa())
                .ok()?
                .checked_mul(10u128.checked_pow(scale - value.scale())?)
        };
        let mut sum = align(free)?.checked_add(align(locked)?)?;
        while scale > 0 && sum.is_multiple_of(10) {
            sum /= 10;
            scale -= 1;
        }
        if sum > MAX_MANTISSA {
            return None;
        }
        Some(Decimal::from_parts(
            sum as u32,
            (sum >> 32) as u32,
            (sum >> 64) as u32,
            false,
            scale,
        ))
    }

    fn valid(self) -> bool {
        self.total().is_some()
    }
}

/// A complete bounded adapter observation of the Spot wallet. Absence of
/// an asset is not proof of zero holdings. No Futures balance is included.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpotWalletSnapshot {
    requested_at: DateTime<Utc>,
    received_at: DateTime<Utc>,
    balances: HashMap<String, SpotWalletBalance>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpotWalletObservation {
    requested_at: DateTime<Utc>,
    received_at: DateTime<Utc>,
    base: SpotWalletBalance,
    quote: SpotWalletBalance,
    symbol: [u8; 32],
    symbol_len: usize,
    base_len: usize,
    tick_size: Decimal,
    lot_size: Decimal,
}

impl SpotWalletObservation {
    pub fn requested_at(self) -> DateTime<Utc> {
        self.requested_at
    }

    pub fn received_at(self) -> DateTime<Utc> {
        self.received_at
    }

    pub fn base(self) -> SpotWalletBalance {
        self.base
    }

    pub fn quote(self) -> SpotWalletBalance {
        self.quote
    }

    /// The compact private identity prevents reattaching a balance observation
    /// to a different pair (including ambiguous concatenated asset names).
    pub fn matches_at(self, instrument: &Instrument, now: DateTime<Utc>) -> bool {
        wallet_pair(instrument).is_some_and(|(base, _)| {
            self.symbol_len == instrument.symbol.len()
                && self.base_len == base.len()
                && self.symbol[..self.symbol_len] == *instrument.symbol.as_bytes()
                && self.tick_size == instrument.tick_size
                && self.lot_size == instrument.lot_size
                && self.valid_at(now)
        })
    }

    pub fn valid_at(self, now: DateTime<Utc>) -> bool {
        self.requested_at <= self.received_at
            && self.received_at <= now
            && self.received_at - self.requested_at <= MAX_REQUEST_AGE
            && now - self.requested_at <= SPOT_WALLET_MAX_AGE
            && self.base.valid()
            && self.quote.valid()
    }
}

fn asset(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 24
        && value
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

// A full Binance Spot wallet can include assets with non-ASCII names.
// Those rows are opaque, exact-match balance identifiers, not authorization
// to trade a Unicode symbol. Keep wallet_pair's ASCII restriction unchanged.
fn inventory_asset(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 32
        && value.chars().all(|c| {
            c.is_ascii_uppercase()
                || c.is_ascii_digit()
                || (!c.is_ascii() && c.is_alphabetic() && !c.is_lowercase())
        })
}

pub fn wallet_pair(instrument: &Instrument) -> Option<(&str, &str)> {
    let base = instrument.base_currency.as_deref()?;
    let quote = instrument.quote_currency.as_deref()?;
    (instrument.venue == Venue::Binance
        && instrument.market_type == crate::MarketType::Crypto
        && instrument.asset_class == AssetClass::Spot
        && instrument.multiplier == Decimal::ONE
        && instrument.tick_size > Decimal::ZERO
        && instrument.lot_size > Decimal::ZERO
        && asset(base)
        && asset(quote)
        && base != quote
        && instrument.symbol.len() <= 32
        && instrument.symbol.strip_prefix(base) == Some(quote))
    .then_some((base, quote))
}

impl SpotWalletSnapshot {
    pub fn new(
        requested_at: DateTime<Utc>,
        received_at: DateTime<Utc>,
        balances: impl IntoIterator<Item = (String, SpotWalletBalance)>,
    ) -> Option<Self> {
        if received_at < requested_at || received_at - requested_at > MAX_REQUEST_AGE {
            return None;
        }
        let mut selected = HashMap::new();
        for (name, balance) in balances {
            if !inventory_asset(&name)
                || !balance.valid()
                || selected.len() == MAX_ASSETS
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
    ) -> Option<SpotWalletObservation> {
        // Bound from request start, not just receipt; never reveal data to a
        // replayed callback before the response was actually received.
        if now < self.received_at || now - self.requested_at > SPOT_WALLET_MAX_AGE {
            return None;
        }
        let (base, quote) = wallet_pair(instrument)?;
        let mut symbol = [0; 32];
        symbol[..instrument.symbol.len()].copy_from_slice(instrument.symbol.as_bytes());
        Some(SpotWalletObservation {
            requested_at: self.requested_at,
            received_at: self.received_at,
            base: *self.balances.get(base)?,
            quote: *self.balances.get(quote)?,
            symbol,
            symbol_len: instrument.symbol.len(),
            base_len: base.len(),
            tick_size: instrument.tick_size,
            lot_size: instrument.lot_size,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    fn instrument() -> Instrument {
        Instrument::new(
            "BTCUSDT",
            crate::MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap()
    }

    #[test]
    fn precise_causal_age_and_missing_asset() {
        let start = DateTime::from_timestamp(100, 0).unwrap();
        let receipt = start + TimeDelta::seconds(1);
        let snapshot = SpotWalletSnapshot::new(
            start,
            receipt,
            [
                (
                    "BTC".into(),
                    SpotWalletBalance {
                        free: dec!(0),
                        locked: dec!(2),
                    },
                ),
                (
                    "USDT".into(),
                    SpotWalletBalance {
                        free: dec!(10),
                        locked: dec!(1),
                    },
                ),
            ],
        )
        .unwrap();
        let mut pair = instrument();
        assert!(
            snapshot
                .observation(&pair, receipt - TimeDelta::nanoseconds(1))
                .is_none()
        );
        let view = snapshot.observation(&pair, receipt).unwrap();
        assert_eq!(view.base.free, Decimal::ZERO);
        assert_eq!(view.quote.free, dec!(10));
        assert!(view.matches_at(&pair, receipt));
        let mut ambiguous = pair.clone();
        ambiguous.base_currency = Some("BT".into());
        ambiguous.quote_currency = Some("CUSDT".into());
        assert!(!view.matches_at(&ambiguous, receipt));
        assert!(
            snapshot
                .observation(&pair, start + SPOT_WALLET_MAX_AGE)
                .is_some()
        );
        assert!(
            snapshot
                .observation(
                    &pair,
                    start + SPOT_WALLET_MAX_AGE + TimeDelta::nanoseconds(1)
                )
                .is_none()
        );
        pair.symbol = "ETHUSDT".into();
        pair.base_currency = Some("ETH".into());
        assert!(snapshot.observation(&pair, receipt).is_none());
        pair.base_currency = Some("BTC".into());
        assert!(wallet_pair(&pair).is_none());
        pair.symbol = "BTCUSDT".into();
        pair.asset_class = AssetClass::Perpetual;
        assert!(wallet_pair(&pair).is_none());
    }

    #[test]
    fn exact_non_ascii_inventory_names_do_not_invalidate_ascii_pair() {
        let now = Utc::now();
        let balance = SpotWalletBalance {
            free: dec!(1),
            locked: dec!(2),
        };
        let snapshot = SpotWalletSnapshot::new(
            now,
            now,
            [
                ("BTC".into(), balance),
                ("USDT".into(), balance),
                ("币安人生".into(), balance),
                ("牛来".into(), balance),
            ],
        )
        .unwrap();
        let pair = instrument();
        assert_eq!(snapshot.observation(&pair, now).unwrap().base(), balance);
        let mut unicode = pair;
        unicode.symbol = "币安人生USDT".into();
        unicode.base_currency = Some("币安人生".into());
        assert!(wallet_pair(&unicode).is_none());
        assert!(snapshot.observation(&unicode, now).is_none());
    }

    #[test]
    fn non_ascii_inventory_does_not_relax_duplicates_or_invalid_identifiers() {
        let now = Utc::now();
        let balance = SpotWalletBalance {
            free: dec!(0),
            locked: dec!(0),
        };
        for invalid in [
            "",
            "btc",
            "BTC USDT",
            "牛 来",
            "牛来-",
            "币安\u{200b}人生",
            "🐂",
            "牛来\n",
            "牛来\u{0}",
            "牛来牛来牛来牛来牛来牛来",
        ] {
            assert!(
                SpotWalletSnapshot::new(now, now, [(invalid.into(), balance)]).is_none(),
                "{invalid:?}"
            );
        }
        assert!(
            SpotWalletSnapshot::new(
                now,
                now,
                [("牛来".into(), balance), ("牛来".into(), balance)]
            )
            .is_none()
        );
        assert!(
            SpotWalletSnapshot::new(
                now,
                now,
                [(
                    "币安人生".into(),
                    SpotWalletBalance {
                        free: dec!(-1),
                        locked: dec!(0)
                    }
                )]
            )
            .is_none()
        );
    }

    #[test]
    fn invalid_snapshot_refused_without_partial_amounts() {
        let now = Utc::now();
        let good = SpotWalletBalance {
            free: dec!(1),
            locked: dec!(0),
        };
        for entries in [
            vec![],
            vec![("BTC".into(), good), ("BTC".into(), good)],
            vec![("btc".into(), good)],
            vec![(
                "BTC".into(),
                SpotWalletBalance {
                    free: dec!(-1),
                    locked: dec!(0),
                },
            )],
            vec![(
                "BTC".into(),
                SpotWalletBalance {
                    free: Decimal::MAX,
                    locked: dec!(1),
                },
            )],
        ] {
            assert!(SpotWalletSnapshot::new(now, now, entries).is_none());
        }
        // Binance Spot (Testnet/Mainnet) includes non-ASCII asset symbols alongside BTC/USDT.
        let unicode_ok = SpotWalletSnapshot::new(
            now,
            now,
            [
                ("BTC".into(), good),
                ("USDT".into(), good),
                ("币安人生".into(), good),
            ],
        );
        assert!(unicode_ok.is_some());
        assert!(
            SpotWalletSnapshot::new(now, now - TimeDelta::nanoseconds(1), [("BTC".into(), good)])
                .is_none()
        );
        assert!(
            SpotWalletSnapshot::new(
                now,
                now + MAX_REQUEST_AGE + TimeDelta::nanoseconds(1),
                [("BTC".into(), good)]
            )
            .is_none()
        );
    }
    #[test]
    fn detached_wallet_view_requires_full_selected_instrument_identity() {
        let now = Utc::now();
        let selected = instrument();
        let balance = SpotWalletBalance {
            free: dec!(10),
            locked: dec!(2),
        };
        let snapshot = SpotWalletSnapshot::new(
            now,
            now,
            [("BTC".into(), balance), ("USDT".into(), balance)],
        )
        .unwrap();
        let view = snapshot.observation(&selected, now).unwrap();
        for changed in [
            Instrument {
                tick_size: dec!(0.02),
                ..selected.clone()
            },
            Instrument {
                lot_size: dec!(0.002),
                ..selected.clone()
            },
            Instrument {
                multiplier: dec!(2),
                ..selected.clone()
            },
            Instrument {
                market_type: crate::MarketType::UsEquity,
                ..selected.clone()
            },
            Instrument {
                venue: Venue::Okx,
                ..selected.clone()
            },
            Instrument {
                asset_class: AssetClass::Perpetual,
                ..selected.clone()
            },
            Instrument {
                base_currency: Some("BT".into()),
                quote_currency: Some("CUSDT".into()),
                ..selected.clone()
            },
        ] {
            assert!(!view.matches_at(&changed, now));
        }
        let updated = Instrument {
            tick_size: dec!(0.02),
            ..selected.clone()
        };
        let replacement = snapshot.observation(&updated, now).unwrap();
        assert!(replacement.matches_at(&updated, now));
        assert!(!replacement.matches_at(&selected, now));
        assert_eq!(replacement.base, view.base);
    }

    #[test]
    fn nonpositive_increments_never_create_spot_wallet_view() {
        let now = Utc::now();
        let balance = SpotWalletBalance {
            free: Decimal::ZERO,
            locked: Decimal::ZERO,
        };
        let snapshot = SpotWalletSnapshot::new(
            now,
            now,
            [("BTC".into(), balance), ("USDT".into(), balance)],
        )
        .unwrap();
        for invalid in [
            Instrument {
                tick_size: Decimal::ZERO,
                ..instrument()
            },
            Instrument {
                tick_size: dec!(-1),
                ..instrument()
            },
            Instrument {
                lot_size: Decimal::ZERO,
                ..instrument()
            },
            Instrument {
                lot_size: dec!(-1),
                ..instrument()
            },
        ] {
            assert!(wallet_pair(&invalid).is_none());
            assert!(snapshot.observation(&invalid, now).is_none());
        }
    }
}

#[cfg(test)]
mod exact_wallet_tests;
