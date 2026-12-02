# F04.03 — Simulated top-of-book slippage estimate

The read-only `BookObservation::estimate_top_of_book_slippage_bps(side, quantity)` estimates the hypothetical spread-crossing cost relative to the observed midpoint. It uses the same detached simulated remaining-depth observation as the causal book context. No additional market data is fetched and no liquidity is consumed.

For a positive quantity completely covered by the selected side's best level (ask for buy, bid for sell), with positive two-sided prices and quantities and a strictly positive spread, the estimate is `((ask - bid) / 2) / (bid + (ask - bid) / 2) * 10000`. The native implementation uses checked Decimal arithmetic. An invalid, future or stale observation, zero or negative quantity, insufficient selected-side liquidity, absent level, locked/crossed prices or arithmetic failure returns `None`.

Drift exposes the same estimate through `ctx.book.estimate_top_of_book_slippage_bps("buy", quantity)` or `("sell", quantity)`. Check `ctx.book` for null before use. A valid call without an available estimate returns null; unsupported argument types or side strings return undefined. Drift numbers use f64, so native Decimal arithmetic remains authoritative. For example, bid 99 and ask 101 yield 100 basis points for either side if the quantity is fully covered.

The estimate is tied to the saved snapshot's decision timestamp, not the current wall clock. Reusing a saved observation does not refresh its age or guarantee that the book is unchanged. It is not a live exchange quote, multi-level market impact model, fee or funding estimate, fill guarantee, or order admission decision. Unvalidated live books remain unavailable.

Verification: native tests exercise the exact quantity and freshness boundaries, malformed books and both sides. The shared replay integration exercises native and actual Drift callbacks with the simulated consumption overlay, including unavailable stale and gapped books.
