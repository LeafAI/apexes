//! Strict admission of the existing signed USD-M balance endpoint.
//! The account alias and other incidental fields are not retained.
use apexes_core::{UsdmWalletBalance, UsdmWalletSnapshot};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::Deserialize;

const MAX_RESPONSE_BYTES: usize = 256 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireBalance {
    asset: String,
    balance: String,
    cross_wallet_balance: String,
    cross_un_pnl: String,
    available_balance: String,
    max_withdraw_amount: String,
    margin_available: bool,
    update_time: i64,
}

fn amount(value: &str) -> Option<Decimal> {
    // Admit exact plain decimal strings; no scientific notation, grouping,
    // leading plus or approximation of out-of-range fractional precision.
    let unsigned = value.strip_prefix('-').unwrap_or(value);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if value.len() > 64
        || whole.is_empty()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
        || (unsigned.contains('.') && fraction.is_empty())
    {
        return None;
    }
    Decimal::from_str_exact(value).ok()
}

impl WireBalance {
    fn into_balance(self) -> Option<(String, UsdmWalletBalance)> {
        let updated_at = match self.update_time {
            0 => None,
            n if n > 0 => Some(DateTime::from_timestamp_millis(n)?),
            _ => return None,
        };
        Some((
            self.asset,
            UsdmWalletBalance {
                wallet: amount(&self.balance)?,
                cross_wallet: amount(&self.cross_wallet_balance)?,
                cross_unrealized_pnl: amount(&self.cross_un_pnl)?,
                available: amount(&self.available_balance)?,
                max_withdraw: amount(&self.max_withdraw_amount)?,
                margin_available: self.margin_available,
                updated_at,
            },
        ))
    }
}

pub(super) fn parse_snapshot(
    raw: &str,
    requested_at: DateTime<Utc>,
    received_at: DateTime<Utc>,
) -> Option<UsdmWalletSnapshot> {
    if raw.len() > MAX_RESPONSE_BYTES {
        return None;
    }
    let rows: Vec<WireBalance> = serde_json::from_str(raw).ok()?;
    let balances = rows
        .into_iter()
        .map(WireBalance::into_balance)
        .collect::<Option<Vec<_>>>()?;
    UsdmWalletSnapshot::new(requested_at, received_at, balances)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use serde_json::{Value, json};

    fn at() -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000, 0).unwrap()
    }

    fn row() -> Value {
        json!({"asset": "USDT", "balance": "100.12345678",
               "crossWalletBalance": "95", "crossUnPnl": "-0.01",
               "availableBalance": "80", "maxWithdrawAmount": "70",
               "marginAvailable": true, "updateTime": 0,
               "accountAlias": "ignored"})
    }

    fn parse(raw: &str) -> Option<UsdmWalletSnapshot> {
        parse_snapshot(raw, at(), at())
    }

    #[test]
    fn exact_plain_decimal_contract() {
        for (raw, expected) in [
            ("0", dec!(0)),
            ("-0.1", dec!(-0.1)),
            ("0001.00", dec!(1)),
            ("123456789.123456789", dec!(123456789.123456789)),
        ] {
            assert_eq!(amount(raw), Some(expected), "{raw}");
        }
        for raw in [
            "",
            "-",
            "+1",
            ".1",
            "1.",
            "1.2.3",
            "1e2",
            "1_000",
            "1,000",
            " 1",
            "1\n",
            "79228162514264337593543950336",
            "0.00000000000000000000000000001",
        ] {
            assert!(amount(raw).is_none(), "{raw}");
        }
    }

    #[test]
    fn strict_required_fields_and_types() {
        assert!(parse(&json!([row()]).to_string()).is_some());
        for field in [
            "asset",
            "balance",
            "crossWalletBalance",
            "crossUnPnl",
            "availableBalance",
            "maxWithdrawAmount",
            "marginAvailable",
            "updateTime",
        ] {
            let mut missing = row();
            missing.as_object_mut().unwrap().remove(field);
            assert!(parse(&json!([missing]).to_string()).is_none(), "{field}");
            let mut null = row();
            null[field] = Value::Null;
            assert!(parse(&json!([null]).to_string()).is_none(), "{field}");
        }
        for (field, value) in [
            ("balance", json!(100)),
            ("availableBalance", json!("1e2")),
            ("marginAvailable", json!("true")),
            ("updateTime", json!("0")),
            ("updateTime", json!(-1)),
            ("updateTime", json!(i64::MAX)),
        ] {
            let mut invalid = row();
            invalid[field] = value;
            assert!(parse(&json!([invalid]).to_string()).is_none(), "{field}");
        }
    }

    #[test]
    fn duplicate_known_wire_field_and_error_envelope_refused() {
        let raw = json!([row()]).to_string();
        let duplicate = raw.replace(
            "\"asset\":\"USDT\"",
            "\"asset\":\"USDT\",\"asset\":\"USDC\"",
        );
        assert_ne!(raw, duplicate);
        assert!(parse(&duplicate).is_none());
        assert!(parse(r#"{"code":-2015,"msg":"denied"}"#).is_none());
        assert!(parse("[]").is_none());
    }

    #[test]
    fn size_bound_is_applied_before_json_decode() {
        let raw = json!([row()]).to_string();
        let exact = format!("{raw}{}", " ".repeat(MAX_RESPONSE_BYTES - raw.len()));
        assert_eq!(exact.len(), MAX_RESPONSE_BYTES);
        assert!(parse(&exact).is_some());
        assert!(parse(&(exact + " ")).is_none());
    }

    #[test]
    fn one_invalid_asset_refuses_otherwise_usable_snapshot() {
        let mut invalid = row();
        invalid["asset"] = json!("USDC");
        invalid["maxWithdrawAmount"] = json!("-1");
        assert!(parse(&json!([row(), invalid]).to_string()).is_none());
        assert!(parse(&json!([row(), row()]).to_string()).is_none());
    }
}
