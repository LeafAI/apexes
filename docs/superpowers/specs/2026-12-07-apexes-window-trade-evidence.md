# Restricted window trade evidence (#267)

## Purpose

A windowed OMS aggregate report is insufficient for exact execution-level
comparison against independently retained venue responses: equal aggregate
quantities and fees may conceal a substituted trade, changed price or
different order identity. Export the individual local fills with the joined
exchange order identities without broadening the existing report reader's
authority. This is a prerequisite for independent per-trade comparison, not
a proof of account or venue-source completeness.

## Operation

Use the existing restricted PostgreSQL report login, independently selected
database identity and a regular selection JSON file. The selection must
include the exact half-open UTC `window` and the expected complete snapshot
`expected_journal_sha256`; both are mandatory in trade-evidence mode. The
existing complete/window report CLI remains unchanged.

```sh
umask 077
export-execution-report --trade-evidence selection.json > trade-evidence.json
```

The database URL is supplied through the existing
`APEXES_EXECUTION_REPORT_POSTGRES_URL` environment variable. The command
runs no DDL, does not initialize an OrderStore, performs no exchange request,
and never accesses order execution methods. The existing restricted-principal,
physical-relation, effective grant, RLS, identity and row-capacity checks
apply unchanged. The window projection and individual trade rows derive from
the same repeatable-read snapshot. A changed complete journal digest refuses
rather than silently selecting a newer database state.

## Wire format

The separate version-1 envelope contains:

- `schema_version` and scope
  `recorded_oms_trade_evidence_in_connected_schema_window`.
- `report`: the existing version-1 restricted execution export containing
  the exact windowed producer report and its database and journal identities.
- `trades`: rows sorted by local fill UUID, with local fill and order UUIDs,
  exchange trade and order IDs, instrument venue/product/symbol/side, price,
  quantity, native fee and nullable fee currency, and retained fill timestamp.

No new account identity is inferred from the schema-wide journal. Exchange
IDs remain exact stored strings, not numeric conversions. A positive native
fee requires a nonempty fee asset; a zero fee retains the stored optional
asset without inventing one. Only fills in the requested half-open interval
are emitted, including fills of orders created before its start.

## Refusal and consistency

Structural/accounting inconsistencies suppress window amounts and refuse
trade-evidence export. Missing exchange order identity also refuses. Warnings
that do not suppress window amounts (for example a persisted reservation
breach) remain visible in the embedded report and produce exit 2. The
ordinary exit 0/1/2 contract is preserved, including no usable output on
admission failure. Discard incomplete stdout on any exit 1.

`WindowTradeEvidenceExport::validate` verifies the version, scope, digest
shapes, sorted exact fill identities, unique venue/symbol trade identities,
timestamp boundaries, native amounts, exact checked per-instrument totals,
native fee totals and filled-order identity set against the retained
projection. This is an internal consistency check, not a full journal replay.
For instance it cannot prove the retained execution price or order identifier
authentic without independently retained evidence. Independently pin the
entire envelope bytes, not just the embedded report, before reviewing.

The existing signature tool accepts the original report envelope only, not
this new outer envelope. Preserve both exact exports separately when signatures
are required. Independent capture custody, account correspondence,
exchange trade comparison, source coverage and regulatory acceptance remain
unqualified. No changes to trading authority or production launch policy.

## Verification

The OMS unit suite exercises window membership, exact identity retention,
round-trip decoding, digest mismatch, structural refusal, warning retention
and tampered projection refusal. The existing dedicated private PostgreSQL
qualification runs the real CLI in both modes and verifies that absent
window/digest, changed journal, and warning statuses behave as specified.
