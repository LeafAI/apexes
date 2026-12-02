# F04.03 — Event-scoped local ledger margin

Native strategies can call `StrategyContext::event_margin(event)` and Drift strategies can read `ctx.margin`. Both expose the same detached observation of a unique configured perpetual event instrument, using the existing local ledger position and computed margin status. Drift labels this source `local_ledger_margin`.

The observation contains margin mode, positive leverage, nonnegative allocated margin, optional margin ratio and optional isolated liquidation price. Cross-margin liquidation price is unavailable; its ratio is account-level rather than position-specific. A missing ratio is not zero. Missing position or margin status, flat position, invalid leverage or allocation, mismatched symbol or venue, Spot and ambiguous instruments are refused. Existing ledger arithmetic and admission policies are unchanged.

The observation is not an authenticated exchange balance, a calculation of available capital or an order authorization. It inherits the local ledger's mark-price and maintenance-tier assumptions; no independent freshness or completeness claim is made. Tests cover native/Drift parity, invalid scope and position state, and actual leveraged replay with and without configured maintenance tiers. No live-service qualification is claimed.
