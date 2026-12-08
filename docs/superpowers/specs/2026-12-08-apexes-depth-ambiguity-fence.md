# Live depth ambiguity fencing under bounded capacity (F04.03 / #253)

The live depth cache has at most 32 product/symbol slots. A depth
update for a distinct product may be refused when that limit is full,
or because it is at/before the new-scope admission boundary. Without
retaining the fact of that conflict, a subsequent product-less ticker
could incorrectly use the existing book for the other product.

Retain a timestamp-only conflict marker on existing matching symbol
slots. A product-less callback is unavailable until the marker is
older than the existing 1,000 ms limit. Scoped updates can still use
their explicitly identified, valid chain. No additional book is
allocated, unrelated existing symbols are unaffected, and no fresh
book is evicted to admit a different scope.

If the rejected scope has no existing matching symbol, its exact
identity cannot be retained within the bound. Newly created slots
inherit the recent global saturation fence as a conservative
ambiguity marker. A new legacy unscoped snapshot cannot be admitted
during that horizon. Explicitly scoped fresh snapshots still admit,
but product-less callbacks cannot guess their identity until the
fence has expired. The global fence does not hide previously admitted,
unrelated books.

Separate the depth source timestamp (which determines actual book
freshness) from the receipt wall timestamp (which determines how long
a scope or rejected product remains relevant to ambiguity). Expired
books release their levels, even if timestamp-only evidence still
occupies the slot. The receipt horizon is inclusive, with expiry one
nanosecond after 1,000 ms. Late, stale or invalidating input cannot
create a fresh book by refreshing identity alone.

Discovery of any explicit supported product retires an active
unscoped legacy book, including when the new scope itself is refused.
That retirement is not an unscoped source invalidation: a valid
same-timestamp native advancing delta following the first explicit
snapshot remains admissible. Actual invalidation still requires a
new snapshot. Product-less callbacks advance matching decision
watermarks even when no observation can be returned; a regressed
callback revokes all candidate chains deterministically.

These are bounded local observation guarantees, not exchange
authentication or evidence of executable liquidity. Source sequence,
freshness, source-selection, quantity and existing admission guards
remain unchanged. No order-submission or exchange network behavior is
changed. Tests cover capacity, delayed receipts, exact time boundaries,
legacy transition, unknown-scope recovery and regressed decisions.
