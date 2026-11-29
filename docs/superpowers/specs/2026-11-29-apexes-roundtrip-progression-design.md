# F04.05 — Causal post-fill valuation and flat Spot round trip

## Contract

Exercise the managed direct Spot path with actual local buy and sell
acceptance, fill and terminal callbacks. The test shares the existing
receipt-bound progression fixture with the single-buy case, preserving
its circuit-trip coverage. A channel-backed market feed receives the
next event only after the preceding order's actual terminal callback;
the driver independently retains the supplied events and simulated
exchange terminal evidence. Do not derive that evidence from the
acknowledged capture or bypass managed order admission.

The round trip starts with 100000 USDT and zero BTC. Buy one BTC at
100, observe a mark of 110, then a trade at 110 and sell at 110.
Observe a final mark after the sell callback. The independently
programmed mock exchange free balances reflect both settlements.
The ordinary risk configuration permits both orders.

Require all four equity observations with applied-fill prefixes
0, 1, 1, 2 and valuations 100000, 100010, 100010, 100010; the
post-buy valuation must include one BTC marked at 110 and 99900
USDT. Verify the exact application prefixes (1, 3), two accepted
orders and two applied fills, two daily count/volume increments,
flat closing positions and realized P&L of 10. Qualify the complete
progression against independently selected wallet and risk handoffs,
persist and independently requalify the witness, and preserve the
original claim and boundary.

## Limits

PostgreSQL, the managed runner and all local callbacks are real;
exchange transport and the independently defined wallet and mark
evidence are mocked. Zero fees only. The test proves a flat prior
boundary suitable for later successor inspection, not an actual
successor or live risk-state restoration. No execution, claim or
startup authority changes. Authoritative marks/funding and upstream
completeness remain unqualified.

## Verification results

Rust 1.99.0, locked dependencies: 246 OMS/EMS/live tests, 900
core/risk/research/engine tests and 27 Binance wiremock REST tests
passed (1,173 total, zero failures, four external ignored). Strict
workspace Clippy, formatting and diff checks passed; disposable
PostgreSQL stopped and removed. The initial sell was correctly refused
because the mock exchange inventory had not been updated after the buy;
the fixture was corrected without changing admission or recovery rules.
Full workspace build/test, independent review, remote CI and real-service
qualification remain outstanding.

## Next

Exercise progression-bound successor qualification from this
nonzero-execution flat boundary with a separately preserved successor
opening allocation, actual risk handoffs and matching state.
Refuse a reset or altered allocation without weakening one-time
startup claims or claiming production restoration.
