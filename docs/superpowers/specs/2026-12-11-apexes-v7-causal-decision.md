# V7 causal native decision bridge (#1194)

This increment connects the merged REST history and exact public market
admission pump to the shared V7 momentum signal. It is deliberately a
diagnostic, not a Strategy registration or a path to the order executor.

The shared Rust indicator and directional-gate implementation is used
by both the existing historical replay and a mark-only completed-range
snapshot. No fabricated trade candle is needed. The snapshot exposes
ATR14, EMA192 and causal 3/7/28-day returns and resets warmup across gaps.
A missing last completed mark yields no snapshot. The snapshot cannot
read the current unfinished candle.

The fixed BTCUSDT public demo subscription uses the existing bounded
native event admission pump. A diagnostic collects trade, mark, bid and
ask prices still fresh at a common observed decision time. All prices
must be positive, the spread positive, their event times at or after the
selected history boundary, and their release times after the completed
history capture. Each price is at most two seconds old. The 1% deviation
gate checks the last trade and both quote sides relative to the mark
using Decimal, not fabricated executable prices. Feed termination or
failure of the public admission bounds returns an error; no reconnect,
fallback or private session is created.

A directional entry candidate is evaluated only within 30 seconds after
a UTC daily boundary, after history is actually known. This is an
explicit diagnostic delay convention, not the historical next-open fill
assumption. The boundary must be the latest completed interval. Funding
must be known strictly before the actual decision and settled strictly
before the selected boundary, with the existing eight-hour-plus-one-minute
age bound. A newly visible settlement at midnight is not substituted for
the preceding settlement. Stale/missing funding, incomplete history,
insufficient momentum or dislocated prices yield no candidate. The
report never authorizes execution, including when the direction is nonzero.

Run only the public diagnostic:
    cargo run --locked -p apexes-engine --bin demo-momentum-observe

The result reports source scope, completed boundary, actual decision
time, mark metrics, funding evidence, price points and skip/candidate
reason. There is no account inventory, settled-equity, order quantity,
fill or submission in this path. The later runtime needs an independently
qualified Decimal quantity/admission bridge, actual settled OMS/equity
inputs, once-per-boundary state, durable checkpoints and restart/recovery,
and bounded paper/runtime qualification. An entry candidate must not
be treated as a trading signal or promotion decision on its own.
