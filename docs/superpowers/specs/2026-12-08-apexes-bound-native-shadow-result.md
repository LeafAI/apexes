# Process-attributed native shadow result (#274)

The finite native shadow workload now has a read-only Linux-local reviewer
that joins the running selected candidate to its exact completed simulated
report and receipt. It reuses the existing kernel socket attribution and
candidate process, policy generation, fence and artifact checks. This
does not start, stop, promote or route a workload.

Select and independently retain the existing running cohort receipt and
the single candidate selection (as documented for the bound health
collector). Use the same independently pinned selection and private
viewer token, plus the original cohort work root:

    python3 scripts/collect_bound_native_shadow.py \
      --selection selected.json --selection-sha256 "$SELECTION_PIN" \
      --state-root /private/cohorts --work-root /private/work \
      --artifact-root /private/artifacts --database /private/policy.db \
      --genesis-release /private/genesis.json --token-file /private/viewer

The selected workload must already have completed its finite replay and
remain running. The selected configuration binds its exact source hash,
health port and viewer token hash. The reviewer checks the private
workload directory against the actual candidate process working directory
and opens only the expected bounded singly-linked result files. It holds
the file/parent identity guards across the collection, verifies exact
report bytes, simulated fill count, finite observation count and retained
receipt bindings. JSON duplicate keys, nonfinite report values and
unexpected receipt fields refuse.

Both read-only HTTP paths undergo unauthenticated and incorrect-token
challenges. The existing socket ownership check runs before transmitting
any bearer and after the complete bounded persistent response. The health
endpoint must remain explicitly not-ready, with no managed, feed or
reconciliation claims; the receipt endpoint must match the retained
projection exactly. Both responses must be cache-disabled and repeated
bytes must match. No remote route, redirect or proxy is used.

A successful result commits to the exact artifact, config, source,
receipt file, served receipt, report and health body digests. It contains
no token or raw strategy/report. It is a local same-user process and file
identity observation, not a proof against a malicious same-UID process,
remote attestation, complete cohort coverage, independent execution
correctness, approval, production readiness or external custody.
The reviewer cannot change the journal or grant trading authority.

Regression tests cover independent identity/count mismatches, strict
authority flags, invalid token, report bytes, malformed JSON and HTTP
responses. The existing native workload integration invokes an additional
disposable two-process cohort, including wrong work root, stable port,
tampered report, altered receipt, unsafe permissions and stopped process
refusals. No real trading, credentials, deployed services or venue access
are used.
