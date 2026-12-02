# F04.03 — Local reservation shortfall

`CapitalObservation::reservation_shortfall()` and the corresponding `ctx.capital.get(asset).reservation_shortfall` Drift field expose the nonnegative difference between tracked reservation and recorded ledger balance, in that asset's units. The result is zero for a fully covered reservation, positive for a deficit and unavailable for an inconsistent observation. Missing asset and unavailable capital scope retain their existing semantics.

This is a derived observation of the same local simulated Spot reservation snapshot, not a new capital calculation or order-admission policy. In particular, the existing restriction to supported event-time Spot sessions is unchanged; it does not describe live exchange free balances, margin availability or per-venue capital. Native tests cover deficits, exact zero, extreme representable values and inconsistent snapshots. Actual replay verifies native and Drift access during the existing reservation lifecycle.
