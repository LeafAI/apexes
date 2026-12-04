# 10.4 — Synthetic shadow canary lifecycle qualification

Refs #274. Existing shadow policy, artifact verification, cohort routing
and health collection remain unchanged. This slice exercises their
integration with a private disposable SQLite journal, inert artifact
bytes, 1,000 fixed synthetic workload identifiers and an authenticated
loopback HTTP health fixture. No artifact is executed.

## Lifecycle

Six selected policy snapshots are inspected: genesis, first stage,
abort, second stage, promotion, rollback. The existing artifact
verifier checks the selected stable/candidate/previous bytes. The
existing router reads a digest-selected manifest for each generation.
The drill independently recomputes every cohort assignment, checks
counts and selected release identities, and confirms deterministic
assignment on repeated calls and when restaging the same candidate.
The fixed candidate and workload identities select 104 of 1,000
identifiers at the 1,000-basis-point threshold. This is not a hard
traffic cap or evidence of actual workload distribution.

The real health collector sends 121 authenticated HTTP requests per
window to an ephemeral IPv4 loopback port. The first fixture window
reports one non-ready observation; promotion is refused and the
candidate is aborted. The second fixture reports healthy observations
and the local shadow policy promotes the candidate. A subsequent
reviewed rollback restores the original stable selection. An exact
historical promotion retry must not alter the rolled-back head.

The drill refuses stale manifests, substituted artifact bytes, failed
health, previous-generation health, identical actor/reviewer labels,
wrong rollback target, stale commands and conflicting operation
identities. Every refusal checks the same retained policy head before
and after the attempt.

## Clock and receipt boundaries

The 30-second sampling schedules use a virtual clock scoped to the
collector module; no actual 30-second readiness observation is
claimed. HTTP requests and response latency measurement are real;
the readiness observations are fixture values, not actual engine
health. The virtual clock is not used by a deployment process.
The receipt records the virtual-clock flag, selected state and
assignment commitments, artifact receipt hashes, window sample/error
counts and health receipt hashes. Hashes are commitments to local
synthetic observations, not independently authenticated evidence.
The disposable journal and artifact bytes are removed at exit;
the summary receipt is not an independently replayable journal.

## Verification

```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts \
  -p test_qualify_canary_lifecycle.py -v
python3 -B -W error::ResourceWarning scripts/qualify_canary_lifecycle.py
```

CI retains a successful synthetic summary for 30 days. The drill takes
no production input, contacts no remote services, and never changes
an existing journal, launches a candidate, switches process routing,
or submits orders. It exercises a local policy rollback only.
Actor and reviewer are synthetic labels, not authenticated operators.
Production process fencing, sustained real-time health, workload
isolation, deployment/rollback orchestration and recovery SLAs remain
unqualified. Issue #274 remains in progress.
