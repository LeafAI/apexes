# Native V7 momentum research replay (#1194)

The first native increment is a pure offline Rust policy and simulator
under apexes-strategy. It has no order executor, exchange client, live
strategy registration or production fallback. It uses the fixed BTCUSDT
Binance USD-M Demo scope and the frozen V7 primary (not the adaptive
ablation). Each chronological window starts flat with independent state.
The entry, exit, cost, funding and risk equations match the research
model, including a UTC daily entry, 7/28-day completed mark momentum,
EMA192, signed prior settlement funding, a one percent opening price
deviation limit, downward lot sizing, daily 3-day reversal, trailing
max(2.5% of entry reference, 12 ATR), 48-bar loss cooldown, and sticky
10 USDT marked close-equity drawdown lock.

The selected input is a bounded SHA-256-pinned JSON file with product,
symbol, start_ms, end_ms, sorted unique sparse trade and mark Bar arrays
(open_ms, open, high, low, close), sorted settlement Funding records
(time_ms, rate, mark_price), selected market rules and nonoverlapping
index windows. All windows are half-open. Missing marks reset indicator
warmup; missing trade candles while exposed flag unresolved coverage.
A missing funding boundary incurs a modeled 30 bps debit. Floating-point
arithmetic follows the paper research only; these are never executable
quantity or price admission receipts. The next observed trade-open
and mark-open are proxies, not simultaneous executable quotes. The
model retains hypothetical terminal exit costs even if admission would
refuse that modeled terminal exit, and explicitly marks such a refusal.

Run the offline command with a separately pinned input:
\`\`\`sh
cargo run --locked -p apexes-strategy --bin demo-momentum-replay -- \\
    /private/selected-input.json EXPECTED_SHA256
\`\`\`

The output includes base and stress window results, entry and exit
ledgers, risk locks, data coverage, fees and funding, and terminal
valuation flags. No historical qualification, profitability guarantee,
live fill, production authorization or automatic promotion is implied.

Remaining runtime prerequisites include causal mark-bar aggregation and
28-day bootstrap, authenticated settlement availability and accounting,
Decimal admission, exact OMS position/equity reconciliation, durable
risk state/checkpoint and restart semantics, and an independently tested
adapter. A successful historical replay must not enable a demo account.

## Local research parity (2026-12-11)

The eight policy regressions passed on aarch64 macOS. A selected 455-day
public Demo BTCUSDT research dataset (43,680 trade bars, 41,985 mark
bars and 1,360 funding records) was replayed against the frozen Python
V7 primary. Across six independent windows and both costs, all 102
entries and 98 explicit exits, risk locks, skip reasons and counters
matched; four modeled terminal valuations account for the remaining
closed trades. The largest difference across the six numeric aggregate
metrics was 4.47e-9 USDT (tolerance 1e-7). The normalized public input
SHA-256 was
`691df57416503cd923e0bfd255715f9fcf99efa6930a8ac85a8979e0e7ce1828`.
The reference source SHA-256 was
`4d047e8f221a3b243a3c30f10ec3b4b215dcb5be5f25eef284658fbeab4d3bc3`.
The operator retains the raw input, independent reference report and
comparison receipt locally. This is model parity on previously seen
history, not independent strategy performance or execution qualification.
