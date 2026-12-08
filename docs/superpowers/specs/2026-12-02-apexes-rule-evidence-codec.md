# F04.03 — Offline historical rule evidence interchange

`HistoricalRuleEvidence::encode_durable` emits canonical JSON with a version-1 envelope, bounded to 256 KiB during serialization. The expected domain-separated historical rule digest is selected separately, not included in the evidence envelope. `HistoricalRuleSelection::decode_selected` refuses empty/oversized data, malformed expected digests, unsupported versions, mismatched policy/scope/commitments and noncanonical encoding. Existing evidence digest semantics are unchanged.

Scope qualification alone does not establish event coverage. Imported selection must still be registered with the offline replay runner alongside a sealed dataset manifest, and checked against the original events before callbacks. The codec operates on supplied bytes; callers are responsible for bounding reads. Engine launch configuration integration is not implemented in this slice. No external source authentication or live authority is claimed.

## Version 2: exact configured instrument commitment

For newly selected evidence, call
`HistoricalRuleEvidence::bind_instrument_scope(&instruments)` before
encoding and selecting its digest. Version 2 carries the complete configured
instrument inventory in strictly increasing symbol order. Its independent
digest uses the domain `apexes-historical-rule-evidence-v2\0`; the
version-1 domain and canonical bytes remain unchanged for old selections.
Neither envelope version can be substituted for the other under an
independently chosen digest.

The bound inventory requires unique Binance Crypto Spot instruments with
unit multiplier, explicit base and quote, exact symbol, and tick/lot
increments matching the selected IOC rule policy. A replay configuration
may reorder the inventory but may not change, remove, duplicate, or add an
instrument. The verification also rejects explicitly non-Spot depth and
mark-price events in the selected Spot timeline. Legacy depth without
product metadata remains locally modeled evidence, not proof of historical
venue product identity.

The offline runner and engine launch preparation both use the same
selection verification. Retained reports include the full bound inventory
and report requalification checks it against the independently selected
scope. Native strategy callbacks recheck the whole configured inventory
without allocating a set; Drift exposes `historical_rules.evidence_version`
and `historical_rules.instrument_scope_bound`. Version-1 policy-only
observations continue to expose version 1 and false. An expired or mismatched
bound selection is not upgraded to selected historical provenance.

These checks do not authenticate the upstream rule publication, prove that
the rules were effective at the claimed time, or authorize live orders.
Version 2 is an opt-in locally selected commitment, not an automatic
migration of existing version-1 evidence. Do not regenerate a digest from
untrusted destination data or silently change the selected version.
