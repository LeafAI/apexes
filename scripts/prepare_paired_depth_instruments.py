#!/usr/bin/env python3
"""Create explicit BTCUSDT no-order replay fixtures, not exchange metadata."""
import argparse
import json
from pathlib import Path

from acquire_depth_evidence import sync_dir, write_bytes


def prepare(root):
    root = Path(root)
    for market, asset_class, tick, lot in (
        ("spot", "Spot", "0.01", "0.00001"),
        ("usd_m_perpetual", "Perpetual", "0.1", "0.001"),
    ):
        instrument = {
            "symbol": "BTCUSDT", "market_type": "Crypto", "venue": "Binance",
            "asset_class": asset_class, "base_currency": "BTC",
            "quote_currency": "USDT", "tick_size": tick, "lot_size": lot,
            "multiplier": "1",
        }
        write_bytes(root / (market + ".json"),
                    (json.dumps(instrument, sort_keys=True) + "\n").encode("utf-8"))
    sync_dir(root)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    prepare(parser.parse_args().root)
