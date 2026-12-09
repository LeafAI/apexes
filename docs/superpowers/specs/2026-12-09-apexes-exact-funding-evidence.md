# F04.03  exact indicative funding evidence and quote payments

A retained mark payload is not qualified merely because its local digest
matches: the outer stream envelope and nested mark must both be named
objects, required fields must have their exact types, relevant duplicates
are refused, and mark/rate strings must be exactly representable plain
decimals. This excludes positional struct encodings, exponent and
separator aliases, and values that would round into the already
normalized mark or funding rate. Normal venue extension fields and
trailing zeros remain supported. The digest still binds only local
bytes, not an exchange signature.

The prospective callback, historical final-boundary callback and
generic supplied-rate cost estimate share signed exact quote arithmetic.
A nonzero quantity must have a representable nonzero quote notional
before a payment is computed; then the exact scaled payment must be
representable. Rates and signed quantities retain the existing payment
sign convention. Known zero is zero only after the notional is
qualified. Powers of ten are cancelled before multiplication where
possible; no floating-point approximation is used for native amounts.
Unrepresentable amounts are unavailable even when a rounded nonzero
amount could be returned. Drift remains a numeric projection.

No funding ledger movement, margin admission, polling, exchange
transport, final-settlement policy or clock continuity changes are made.
The local wire contract is not independent venue authentication.
Qualification covers exact decimal boundaries, duplicate and malformed
objects, retained payload mutation with recomputed digests, payment
signs, zero versus unavailable, overflow and fractional precision loss.
