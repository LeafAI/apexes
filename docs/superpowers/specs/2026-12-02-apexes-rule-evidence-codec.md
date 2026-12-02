# F04.03 — Offline historical rule evidence interchange

`HistoricalRuleEvidence::encode_durable` emits canonical JSON with a version-1 envelope, bounded to 256 KiB during serialization. The expected domain-separated historical rule digest is selected separately, not included in the evidence envelope. `HistoricalRuleSelection::decode_selected` refuses empty/oversized data, malformed expected digests, unsupported versions, mismatched policy/scope/commitments and noncanonical encoding. Existing evidence digest semantics are unchanged.

Scope qualification alone does not establish event coverage. Imported selection must still be registered with the offline replay runner alongside a sealed dataset manifest, and checked against the original events before callbacks. The codec operates on supplied bytes; callers are responsible for bounding reads. Engine launch configuration integration is not implemented in this slice. No external source authentication or live authority is claimed.
