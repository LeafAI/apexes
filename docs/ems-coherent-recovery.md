# Coherent OMS/EMS recovery inspection

Coherent checkpoint receipt v2 binds the strategy checkpoint to the OMS
order/fill journal and the EMS parent/child/allocation journal. The retained
EMS witness includes parent callback phases and a digest of all canonical
parent, child-link, and allocation rows. A v2 selection is accepted only when
its counts, digest, callback ordering, unique intent ordinals, parent IDs, and
terminal phases are structurally valid.

`OrderStore::inspect_coherent_recovery` now re-derives that combined witness
under the same bounded transaction and returns a complete read-only snapshot:

- all OMS orders and fills, including EMS child orders;
- direct accepted intent identities only (EMS child orders are not direct
  strategy intents);
- exact fill and terminal delivery sequences;
- the selected EMS receipt plus bounded canonical JSONB text for parent
  rows, child links, and capital-allocation rows. Child links are ordered by
parent/child identity and their per-parent sequence numbers are checked for
contiguity. EMS child orders are present
  in the same snapshot's OMS order list and are linked by their child IDs.
  Keeping canonical JSON text preserves PostgreSQL `NUMERIC` precision
  instead of round-tripping through JSON floating-point values.

The EMS snapshot is limited to 64 MiB, 2,048 parents, and the existing bounded
child journal. It is not silently truncated. A changed row, count, schema,
callback prefix, or digest refuses inspection. The read transaction locks the
same journal tables used by checkpoint publication, so the returned OMS and
EMS rows belong to the verified boundary.

This is an inspection capability, not a restart token or execution authority.
It does not replay callbacks, mutate OMS/EMS state, consume the startup claim,
or authorize a live session. Application-level restart still needs an
independently retained selection and the normal startup gates, account
reconciliation, risk restoration, and operator qualification.

## Offline verification

`EmsRecoverySnapshot::verify()` can be run after the database connection has
closed. It checks that the parent rows are strictly UUID-ordered, callback
receipts are one-to-one with parents, callback phases match the terminal
parent status, and each callback's intent ordinal matches the durable row.
It rejects any pending dispatch marker. Child links must have unique dispatch
IDs, unique per-parent sequence numbers starting at zero, valid parent IDs,
and deterministic parent/child ordering. Allocation IDs must exactly equal
the parent IDs. Finally it recomputes the domain-separated SHA-256 commitment
for the parent, child-link, and allocation row text and compares it with the
independently selected EMS receipt.

The snapshot never parses PostgreSQL `NUMERIC` values into floating-point
numbers for hashing. Each row is retained as canonical `jsonb::text`; the
hash is over those exact UTF-8 bytes plus the row identity, matching the
publication-time witness algorithm. The 64 MiB cap is checked before loading
the row payloads, and count mismatches or oversized snapshots are refused
rather than truncated.
