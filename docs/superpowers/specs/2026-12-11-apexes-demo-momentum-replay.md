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
