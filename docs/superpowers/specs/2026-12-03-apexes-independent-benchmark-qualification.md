# F03.05 — Independent fixed-unit benchmark qualification

Retain hand-calculated synthetic reference cases in `crates/apexes-backtest/tests/leveraged_benchmark.rs`. Initial capital is 1000 quote units and entry price is 100. With fixed units, 10 bps entry cost and 20 bps exit cost, the final reference equities for 1x at 120, 2x at 80 and 3x at 110 are 1196.6, 594.8 and 1290.4 respectively. With a flat price, 2x leverage and 5 bps per day on opening notional, holding costs for half a day and a day are 0.5 and 1, giving final equities 993.5 and 993.

The terminal reference is available at the inclusive 1000 ms freshness boundary, but unavailable at 1001 ms. With no fees, 2x fixed-unit exposure has positive equity at price 50.01 but exhausts collateral at 50; a subsequent price recovery cannot qualify the exhausted path.

2026-12-03: 18 leveraged benchmark, 3 observed funding and 7 portfolio benchmark integration tests passed. Strict leveraged benchmark integration Clippy passed. The independently calculated cases qualify synthetic methodology, not historical exchange funding authenticity, executable benchmark prices or liquidation modeling. F03.05 remains in progress pending that evidence.
