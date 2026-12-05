# Order, position and risk operator surface (9.4)

The operator console exposes a deliberately narrow mutation surface for a
running **live** session. It does not turn paper/backtest sessions into an
execution surface and it does not treat a UI click as exchange confirmation.

## Authorization and confirmation

- The engine authenticates named bearer tokens and applies the existing
  `viewer` / `operator` role gate to every command frame. Viewers retain
  read-only positions, balances, open orders and risk visibility; manual
  order entry, cancellation and risk editing are not rendered for them.
- The engine writes the authenticated actor and full command payload to the
  security audit sink before forwarding a command. Refused viewer commands
  are audited as `command_denied`.
- Every order submission, cancellation and risk-policy update requires an
  explicit review/confirmation in the console. The engine remains the
  authorization and validation boundary; client-side checks are convenience,
  not a trust boundary.
- Risk-sensitive commands are drained and executed in authenticated arrival
  order. In particular, a risk-policy update that precedes an order in the
  command channel is applied before that order is evaluated.

## Manual order entry

Only live sessions expose Market and Limit order entry. The console requires
an instrument symbol, side and positive quantity; Market orders must not
carry a price and Limit orders require a positive price. The unified event
loop then:

1. Resolves the symbol against the session's configured instruments.
2. Conforms the intent to configured exchange symbol rules.
3. Runs the configured pre-trade risk checker and market-condition gate using
   the same account positions, balances and working orders as strategy orders.
4. Submits through the live OMS adapter. Simulated executors reject manual
   submission by default.
5. Records submission/refusal evidence in the order log and publishes an
   operator notice. Subsequent exchange fills remain authoritative.

This surface intentionally excludes advanced order types, arbitrary venues,
and manual execution in paper/backtest mode.

## Cancellation and order state

A cancellation request must refer to an order in the latest authoritative
open-order snapshot when reviewed and is checked again at confirmation. The
engine routes the request to the live OMS adapter. A successful cancel request
is not displayed as a terminal cancellation: the console waits for exchange
reconciliation to update the order's actual state. A fill racing with cancel
remains possible and is reflected by the normal order/fill stream.

## Live risk-limit editing

The current validated policy is included in session snapshots. Operators may
edit the maximum order quantity, maximum order notional, maximum position per
symbol and daily accepted-order count; minimum account equity and maximum
daily volume are optional. Live validation requires all core limits to be
configured and positive, a nonzero daily count, a nonnegative equity floor,
and a positive optional volume cap.

The engine validates again and atomically replaces the registered built-in
live `LimitChecker` policy. A policy update is refused if no live checker is
registered. The updated thresholds and operator notice are published in the
next session snapshot; the editor retains submitted values while awaiting that
acknowledgment. Strategy-generated and manual orders share the same checker.

## Multi-session visibility and limits of qualification

The existing session overview and session-scoped operator connections provide
navigation and status across managed sessions; each command remains bound to
the selected session's authenticated websocket. This change does not add a
cross-account bulk-order interface or a portfolio-wide risk editor. The role
model remains the existing two levels (`viewer` and `operator`), not a
per-symbol or per-operation entitlement matrix.

Automated tests cover input validation, confirmation, stale cancellation
refusal, role denial, authenticated websocket forwarding, risk-limit
validation/application, and FIFO ordering of policy/order/cancel commands.
CI is the qualification environment for the full UI and integration suites.
Passing these tests does not claim a live exchange order was executed or
cancelled against production credentials.
