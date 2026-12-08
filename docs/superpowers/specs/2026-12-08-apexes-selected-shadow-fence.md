# Selected local shadow process stop and switch (#274)

A stale controller previously checked a process outside the supervisor
mutation lock and later called stop or switch, which rediscovered the
current process. A concurrent cooperating controller could replace the
original child between those operations. Checking the current child's
kernel identity is insufficient: the current child may not be the child
selected by the stale controller.

The selected mutation now binds all five fields from the caller's
original process observation: fence, release_id, pid, process_start and
process_group. These are compared under the same supervisor lock that
guards the signal and durable state transition. A changed generation or
identity refuses before a signal, launch or state mutation. The existing
kernel process/group check remains mandatory. The comparison is also
used in the service wrapper's readiness and monitoring observations.

## Managed local shadow controllers

Cohort rollback and stop use the originally retained cohort entry rather
than a precheck outside the workload's lock. A replacement is not
adopted, and partial-stop remains explicit in the receipt. A stopped
record can acknowledge the selected stop only with the same fence and
no remaining members in the original process group. A missing state
file is not a successful acknowledgement.

The systemd wrapper retains the exact selection returned by its own
start. It passes that selection to policy-following switches and to
normal or exceptional stop. After a successful switch it adopts only
the newly returned selected child, before post-switch status
verification. Failed verification and cleanup cannot adopt an intervening
replacement. Invalid watchdog environment is refused before child launch.
Systemd cgroup cleanup and stale-record recovery retain their existing
scope; this is not a claim that independent systemd instances share
cgroup ownership safely.

## Explicit operator use

Existing manual stop-shadow and switch-shadow calls without an expected
selection retain their current-record semantics for compatibility.
For an operation targeting a previously observed process, use the
existing status action, independently retain its selected process
identity, and supply both selection arguments. The selection file
contains exactly the five fields above, with canonical JSON encoding
(sorted keys, compact ASCII JSON, trailing newline). Retain its SHA-256
independently. For example, with the existing common supervisor flags:

    stop-shadow --expected-process selected-process.json \
      --expected-process-sha256 "$PROCESS_PIN"

or:

    switch-shadow --role stable --expected-process selected-process.json \
      --expected-process-sha256 "$PROCESS_PIN"

Both arguments must be supplied together. Noncanonical input, missing
or additional fields, invalid values, wrong pin and selected identity
mismatch refuse. The input is bounded and read via the existing
regular-file pinning helper, with the verified selection copied before
mutation. Use the exact selected local state
and lock paths and keep their parent directories trusted.

The comparison is a cooperative same-host fence, not a distributed
lease, malicious-same-user defense, cgroup security proof, remote
process attestation or deployment authority. No live execution or order
route is introduced. A successful local shadow stop is not exchange
reconciliation or live rollback qualification.

Disposable-process tests cover a real replacement between selection
and mutation, wrong fence and equal-fence identity mismatch, selected
stop idempotency, selected switch, missing state, held lock, invalid
selection and CLI pin refusal. Cohort and systemd race regressions
exercise stale stop and exceptional cleanup without adopting a
replacement child.
