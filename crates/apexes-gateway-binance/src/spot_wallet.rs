//! Read-only Spot wallet wire evidence, separate from order preflight.
use super::wallet_wire::{Object, amount};
use apexes_core::{SpotWalletBalance, SpotWalletSnapshot};
use chrono::{DateTime, Utc};
use serde::Deserialize;

const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
const MAX_ASSETS: usize = 4096;

#[derive(Deserialize)]
struct WireAccount {
    balances: Vec<Object<WireBalance>>,
}

#[derive(Deserialize)]
struct WireBalance {
    asset: String,
    free: String,
    locked: String,
}

pub(super) fn parse_snapshot(
    raw: &str,
    requested_at: DateTime<Utc>,
    received_at: DateTime<Utc>,
) -> Option<SpotWalletSnapshot> {
    if raw.len() > MAX_RESPONSE_BYTES {
        return None;
    }
    let Object(account): Object<WireAccount> = serde_json::from_str(raw).ok()?;
    if account.balances.is_empty() || account.balances.len() > MAX_ASSETS {
        return None;
    }
    let balances = account
        .balances
        .into_iter()
        .map(|Object(row)| {
            Some((
                row.asset,
                SpotWalletBalance {
                    free: amount(&row.free)?,
                    locked: amount(&row.locked)?,
                },
            ))
        })
        .collect::<Option<Vec<_>>>()?;
    SpotWalletSnapshot::new(requested_at, received_at, balances)
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{AssetClass, Instrument, MarketType, Venue};
    use chrono::TimeDelta;
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    fn at() -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000, 0).unwrap()
    }

    fn parse(raw: &str) -> Option<SpotWalletSnapshot> {
        parse_snapshot(raw, at(), at())
    }

    #[test]
    fn accepts_named_exact_string_rows_and_preserves_explicit_zero() {
        let raw = r#"{"balances":[{"asset":"BTC","free":"0","locked":"0.12345678"},
            {"asset":"USDT","free":"12.34","locked":"2","unknown":null}],
            "permissions":["SPOT"]}"#;
        let snapshot = parse(raw).unwrap();
        let i = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        let view = snapshot.observation(&i, at()).unwrap();
        assert_eq!(view.base().free, Decimal::ZERO);
        assert_eq!(view.base().locked, dec!(0.12345678));
        assert_eq!(view.quote().free, dec!(12.34));
        assert_eq!(view.quote().locked, dec!(2));
    }

    #[test]
    fn refuses_positional_records_duplicate_fields_and_duplicate_assets() {
        for raw in [
            r#"[[{"asset":"BTC","free":"0","locked":"0"}]]"#,
            r#"{"balances":[["BTC","0","0"]]}"#,
            r#"{"balances":[{"asset":"BTC","free":"0","free":"1","locked":"0"}]}"#,
            r#"{"balances":[{"asset":"BTC","asset":"BTC","free":"0","locked":"0"}]}"#,
            r#"{"balances":[{"asset":"BTC","free":"0","locked":"0","locked":"0"}]}"#,
            r#"{"balances":[],"balances":[{"asset":"BTC","free":"0","locked":"0"}]}"#,
            r#"{"balances":[{"asset":"BTC","free":"0","locked":"0"},{"asset":"BTC","free":"0","locked":"0"}]}"#,
        ] {
            assert!(parse(raw).is_none(), "{raw}");
        }
    }

    #[test]
    fn required_types_and_exact_amounts_never_round_or_infer_zero() {
        let row = serde_json::json!({"asset":"BTC","free":"1","locked":"2"});
        for field in ["asset", "free", "locked"] {
            let mut missing = row.clone();
            missing.as_object_mut().unwrap().remove(field);
            assert!(parse(&serde_json::json!({"balances":[missing]}).to_string()).is_none());
            let mut null = row.clone();
            null[field] = serde_json::Value::Null;
            assert!(parse(&serde_json::json!({"balances":[null]}).to_string()).is_none());
        }
        for field in ["free", "locked"] {
            for value in [
                serde_json::json!(0),
                serde_json::json!(0.01),
                serde_json::json!("1e2"),
                serde_json::json!("-0.01"),
                serde_json::json!("0.00000000000000000000000000001"),
                serde_json::json!("79228162514264337593543950336"),
                serde_json::json!("+1"),
            ] {
                let mut bad = row.clone();
                bad[field] = value;
                assert!(parse(&serde_json::json!({"balances":[bad]}).to_string()).is_none());
            }
        }
    }

    #[test]
    fn body_cardinality_time_and_arithmetic_bounds() {
        let raw = r#"{"balances":[{"asset":"BTC","free":"0","locked":"0"}]}"#;
        let exact = format!("{raw}{}", " ".repeat(MAX_RESPONSE_BYTES - raw.len()));
        assert!(parse(&exact).is_some());
        assert!(parse(&(exact + " ")).is_none());
        assert!(parse_snapshot(raw, at(), at() - TimeDelta::nanoseconds(1)).is_none());
        assert!(parse_snapshot(raw, at(), at() + TimeDelta::seconds(5)).is_some());
        assert!(
            parse_snapshot(
                raw,
                at(),
                at() + TimeDelta::seconds(5) + TimeDelta::nanoseconds(1)
            )
            .is_none()
        );
        assert!(parse(r#"{"balances":[]}"#).is_none());
        assert!(parse(r#"{"balances":[{"asset":"BTC","free":"79228162514264337593543950335","locked":"1"}]}"#).is_none());
        let rows: Vec<_> = (0..=MAX_ASSETS)
            .map(|n| {
                serde_json::json!({
                    "asset": format!("COIN{n}"), "free":"0", "locked":"0"
                })
            })
            .collect();
        assert!(parse(&serde_json::json!({"balances": &rows[..MAX_ASSETS]}).to_string()).is_some());
        assert!(parse(&serde_json::json!({"balances": rows}).to_string()).is_none());
    }
}

#[cfg(test)]
mod exact_total_tests {
    use super::*;
    use apexes_core::{AssetClass, Instrument, MarketType, Venue};
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    fn parse(raw: &str) -> Option<SpotWalletSnapshot> {
        let now = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        parse_snapshot(raw, now, now)
    }

    #[test]
    fn refuses_individually_valid_decimal_strings_with_inexact_total() {
        for (free, locked) in [
            ("10", "0.0000000000000000000000000001"),
            (
                "79228162514264337593543950335",
                "0.0000000000000000000000000001",
            ),
            ("7922816251426433759354395033.5", "0.1"),
        ] {
            for (a, b) in [(free, locked), (locked, free)] {
                let raw = serde_json::json!({"balances":[
                    {"asset":"BTC","free":"1","locked":"0"},
                    {"asset":"USDT","free":a,"locked":b}
                ]});
                assert!(parse(&raw.to_string()).is_none());
            }
        }
    }

    #[test]
    fn exact_large_total_and_independent_zero_row_survive_decoder() {
        let raw = serde_json::json!({"balances":[
            {"asset":"BTC","free":"0","locked":"0.0000000000000000000000000001"},
            {"asset":"USDT","free":"7922816251426433759354395033.5","locked":"0.5"}
        ]});
        let snapshot = parse(&raw.to_string()).unwrap();
        let i = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        let now = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let view = snapshot.observation(&i, now).unwrap();
        assert_eq!(view.base().total(), Some(Decimal::new(1, 28)));
        assert_eq!(
            view.quote().total(),
            Some(dec!(7922816251426433759354395034))
        );
        assert_eq!(view.base().free, Decimal::ZERO);
    }
}
