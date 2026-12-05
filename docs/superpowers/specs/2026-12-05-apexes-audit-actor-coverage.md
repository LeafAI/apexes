# 11.2 — Selected audit principal coverage

Part of issue #245. The role-level evidence review reports a union of
observed command kinds. This union can conceal gaps: one operator may
have only a Pause observation and another only a Resume observation.
The principal review distinguishes these observations without treating
them as proof of actual permissions or successful effects.

## Offline use

```sh
python3 -B scripts/review_audit_actor_coverage.py evidence/audit-set \
    --sha256 "$EXPECTED_AUDIT_SET_SHA256"
```

Use the existing separately selected audit-set manifest, with both logs
and both policy manifests in its fixed closure. The complete closure
remains descriptor-pinned through both component reviews and final
digest verification. Existing engine role, gateway policy, and
structural verification remains unchanged; the new report adds
principal-specific engine diagnostics.

## Principal and role coverage

Listed actor labels are local ordinals in sorted selected policy order.
Unlisted labels are local ordinals in first-observation file order.
Raw actor identifiers, parameter names/values, and command reason
payloads are not emitted by the additional diagnostic. Labels are not
stable identities across independently selected reports; the policy
digest and selected policy are necessary to interpret listed ordinals.
Treat the report as private evidence, not an anonymization guarantee.

Every listed actor is included, even if it has no recorded actions.
Unlisted actors are retained separately with no expected permissions.
Anonymous unauthorized requests are classified by the fixed path
rather than attributed to a principal, even if the policy happens
to contain a similarly named actor.

For each principal report observed connection roles, pre-effect
commands, role denials, managed resume refusals, and canary health
categories. Operators' expected command observations are pre-effect
commands; viewers' are role denials. Managed resume refusals are not
role denials. A role's union of observed command kinds is distinct
from a principal having all kinds observed. Report unobserved
principals, per-command principal counts, matching connection
counts, individually complete command-kind counts, and whether
any individual also has a matching connection observation.

Each command is classified against the prior selected file prefix:
matching expected role seen, only other role seen, or no connection
seen. For unlisted actors, any prior connection is in the
other-role-only category because no expected role exists.
A later connection never changes a prior classification.
These categories are not matched requests, sessions, or proofs that
a connection remained active; no ordering by wall clock is inferred.

The new counts reconcile to the existing per-role counters, total
record/action counts, unauthorized path counts, and records without
preceding actor connections. Unknown record shapes remain refused by
the structural reviewer. Bounded actor and record limits still apply.

## Verification and limitations

```sh
python3 -B -W error::ResourceWarning -m unittest discover \
    -s scripts -p test_review_audit_actor_coverage.py -v
```

Regression tests cover aggregate-union versus individual coverage,
unobserved and unlisted actors, contradictory role observations,
managed refusals, nonretroactive file-prefix counting, redacted output,
selected policy changes and whole-closure replacement refusal.

The result does not attest actual token identity, user management,
token rotation, per-instrument permissions, command application,
session correlation, runtime configuration or complete audit logging.
No credentials, network endpoints or production audit files are
required. Issue #245 remains in progress.
