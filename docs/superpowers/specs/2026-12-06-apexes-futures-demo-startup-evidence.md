# Futures demo startup failure evidence (#825)

The execution operator already binds its JSON report to the exact retained
plan stdout digest and validated runtime contract. Once admission reaches
the ownership boundary, an error must not leave the operator with only
an ambiguous exit code and free-form stderr. This increment retains one
structured local report for every explicit startup outcome after that
boundary, with a separate human-readable failure diagnostic on stderr.

| Stop reason | Local claim observation | Release reported | Exit |
| --- | --- | --- | --- |
| requested_before_claim | false | false | 0 |
| ownership_claim_refused | null (unknown) | false | 1 |
| requested_after_claim | true | verified result only | 0 if released, else 1 |
| session_startup_refused | true | false | 1 |
| requested_after_startup | true | verified result only | 0 if released, else 1 |
| market_startup_failed | true | verified result only | 1 |
| execution_startup_refused | true | false | 1 |

A failed claim cannot establish that a marker is absent: a database
update could have committed before a response was lost, or the previous
owner may already require recovery. A refused claim is represented by
JSON null rather than false. A failed session or execution startup
after an acknowledged claim reports the claim and does not infer
release from dropped process resources. In those cases, the operator
must inspect the original owner marker. The report never asserts
authenticated exchange qualification or authorizes automatic restart,
marker deletion, ownership release, flattening, or order replay.

The existing pre-claim validation remains fail-closed: invalid source,
risk bounds, product pins, credentials and relay configuration still
produce a refusal, not an execution report. An abruptly killed process,
serialization failure, or missing/truncated stdout is also not evidence
of absence or a clean shutdown. Keep the observed process status and
exact selected plan/report digests independently.

The offline reviewer now distinguishes an unknown claim from a proven
local claim/not-claimed report, accepts only the enumerated
reason/claim/release combinations, and rejects forged clean-release
or restart flags. Its positive review remains a local consistency
result only.

Regression tests include exhaustive typed startup outcome mapping,
real CLI refusal with an intentionally invalid PostgreSQL port and
fictional credentials (no database connection or venue call),
direct/relay execution-contract binding to actual plan stdout, and
negative mutations to the independent reviewer. Authenticated demo
end-to-end qualification remains required before closing #825.
