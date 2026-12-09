//! Offline preparation of a domain-separated Spot account commitment.
//! The independently obtained UID is read on stdin, never argv or logs.
use apexes_gateway_binance::{BinanceNetwork, spot_account_commitment};
use clap::Parser;
use std::io::{Read, Write};

#[derive(Parser)]
#[command(about = "Commit an independently obtained Binance Spot account UID")]
struct Args {
    #[arg(long)]
    network: BinanceNetwork,
    #[arg(long)]
    expected_sha256: Option<String>,
}

fn prepare(
    network: BinanceNetwork,
    raw: &[u8],
    expected: Option<&str>,
) -> Result<String, &'static str> {
    let raw = std::str::from_utf8(raw).map_err(|_| "invalid selected account UID")?;
    let value = raw
        .strip_suffix("\r\n")
        .or_else(|| raw.strip_suffix('\n'))
        .unwrap_or(raw);
    if value.is_empty()
        || value.len() > 20
        || value.starts_with('0')
        || !value.bytes().all(|b| b.is_ascii_digit())
    {
        return Err("invalid selected account UID");
    }
    let uid = value
        .parse::<u64>()
        .map_err(|_| "invalid selected account UID")?;
    let pin = spot_account_commitment(network, uid).ok_or("invalid selected account UID")?;
    if expected.is_some_and(|p| p != pin) {
        return Err("selected account commitment mismatch");
    }
    Ok(pin)
}

fn main() -> Result<(), &'static str> {
    let args = Args::parse();
    let mut raw = Vec::new();
    std::io::stdin()
        .lock()
        .take(23)
        .read_to_end(&mut raw)
        .map_err(|_| "account input unavailable")?;
    let pin = prepare(args.network, &raw, args.expected_sha256.as_deref())?;
    std::io::stdout()
        .lock()
        .write_all(pin.as_bytes())
        .map_err(|_| "account commitment output unavailable")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_single_line_uid_and_independent_pin() {
        let pin = prepare(BinanceNetwork::Mainnet, b"123\n", None).unwrap();
        assert_eq!(
            pin,
            prepare(BinanceNetwork::Mainnet, b"123\r\n", Some(&pin)).unwrap()
        );
        assert_eq!(
            pin,
            prepare(BinanceNetwork::Mainnet, b"123", Some(&pin)).unwrap()
        );
        assert!(prepare(BinanceNetwork::Testnet, b"123", Some(&pin)).is_err());
        assert!(prepare(BinanceNetwork::Mainnet, b"124", Some(&pin)).is_err());
    }

    #[test]
    fn invalid_or_ambiguous_input_is_refused_without_echo() {
        for raw in [
            b"".as_slice(),
            b"0",
            b"0123",
            b" 123",
            b"123 ",
            b"-123",
            b"+123",
            b"123.0",
            b"123\n456",
            b"18446744073709551616",
            b"123\n\n",
            b"\xff",
        ] {
            assert_eq!(
                prepare(BinanceNetwork::Mainnet, raw, None),
                Err("invalid selected account UID")
            );
        }
    }
}
