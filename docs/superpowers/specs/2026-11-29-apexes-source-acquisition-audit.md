# F04.05 — Actual source acquisition audit

## Objective and scope

PR #212 (master 43ec72c) sealed the durable reference-depth source
comparison witness. The next qualification requires actual separately
acquired collector evidence and independently retained matching reference
and recovery selections. This audit is read-only and scoped to the
connected macOS workstation, not an assertion about every workstation,
remote service, backup, arbitrary filename, or unmounted storage.

## Observed availability

- Inspected the three local Apexes worktrees, the Apexes runtime directory,
  application-support directory and temporary files (bounded to two levels
  of subdirectories for the temporary root). Excluded build/vendor metadata
  and symlinks. No tracked collector/reference artifacts were identified.
- Inspected first records of 62 JSONL candidates: 20 runtime audit files
  and 42 temporary files. None had the schema-v1 raw-depth collector header
  (kind, schema version, run ID, market and symbol). Searched named
  reference/receipt/collector/observation/capture/qualification JSON files
  up to 16 MiB for a qualified capture bundle or coverage receipt. Found
  neither. Test-session audit logs and test-runner artifacts do not qualify
  as original collector evidence.
- The explicit APEXES_CAPTURE_CLICKHOUSE_URL environment variable is unset;
  CLICKHOUSE_URL, DATABASE_URL and APEXES_POSTGRES_URL are also unset.
  Only presence was checked; no configuration secrets were read or logged.
- Docker is installed but the Colima default profile is stopped; Docker
  cannot connect to its socket. The read-only local ClickHouse ping at
  127.0.0.1:8123 failed and PostgreSQL readiness at localhost:5432
  reported no response. No services were started or data mutated.
- No actual matching independent reference or original coverage/run
  selection was identified. A collector alone cannot supply these inputs.

## Resumption preflight

Obtain the actual original schema-v1 collector JSONL journal and complete
ordered capture export, with independently retained source ID, journal
SHA-256 and manifest selection. If original persisted batches exist in a
configured dedicated ClickHouse capture store, the existing read-only
export command can reconcile the journal with them:

```sh
historical-manifest qualify-collector /path/to/original-journal.jsonl
```

The command requires APEXES_CAPTURE_CLICKHOUSE_URL to be explicitly
configured; retain the result and independently selected manifest digest
using the existing source contract. A fresh public-only raw-depth capture
may be useful for future acquisition, but is not evidence for an old
execution boundary. It requires a dedicated store and existing receipt
directory; never supply trading credentials or place orders for acquisition.

Separately obtain the actual selected reference receipt and original
completed observation records with compatible SourceAvailability clock,
plus the selected coverage, agreement, overlap, successor/sequence and
original run evidence (including original adjacent links where applicable).
Preserve all independent digest selections and the original durable
stores. Requalify via the existing reference-depth source receipt APIs;
require the exact stored-clock mapping, complete source subsequence,
native identities and canonical payload agreement. Report covered versus
reference-only support and unsupported event families separately.
Do not construct a purported independent source from reference records or
an independent reference from the collector export.

## Outcome and sequencing

Actual source qualification is blocked by missing matching original
evidence on this inspected workstation; database services are additionally
unavailable. No real-source comparison was executed. No source
completeness, authenticated upstream provenance, actual live arrival
time, real-exchange execution or restoration is established. The
mocked tests and verification results in PR #212 remain historical
results, not new test runs from this audit.

Continue the outstanding periodic coherent-capture work identified in
the execution plan while acquisition is blocked. The existing unified
loop publishes checkpoints only at the terminal completed boundary,
after supplemental fill quiescence. Design an opt-in detached periodic
candidate at exact completed callback boundaries before considering
authoritative multi-boundary publication. Preserve terminal publication,
one-time claim, all runtime authority gates and existing recovery
contracts. No runtime implementation or service configuration was
changed by this audit.
