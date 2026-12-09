# Immutable exact Spot wallet observations

F04.03 Spot snapshot qualification previously accepted checked decimal
addition, which can silently round away nonzero low-order digits. It
also exposed public writable timestamps and balances on the detached
observation, so a copied observation could relabel its evidence.

Use exact nonnegative two-amount addition with normalized mantissas,
checked u128 alignment and final scale normalization. A representable
total survives even when its unnormalized mantissa exceeds 96 bits.
Unrepresentable totals and negative amounts fail closed at snapshot
construction, including assets outside the selected pair. Zero remains
known. No aggregation across distinct currencies or accounts.

Make SpotWalletObservation timestamps and balances private, expose
copy-returning requested_at(), received_at(), base(), quote() accessors
consistent with USD-M evidence. The compact pair identity and Copy
contract remain intact. This is an intentional native accessor migration;
all in-tree consumers updated. Drift preserves existing fields and adds
total per asset, computed exactly before conversion to its Number type.
No changes to wallet refresh, freshness clock, order admission, account
allocation, settlement or balance accounting. USD-M fields remain
independent signed values with no invented balance relation.

Regression coverage includes exact decimal oracle, high precision
rounding, representable normalization, whole snapshot refusal, detached
copy isolation, signed REST payloads, cache propagation and strategy
callback exposure. Actual external venue qualification remains pending.
