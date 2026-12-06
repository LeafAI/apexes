# Futures demo operator local report review (#825)

The operator now emits versioned execution and startup reports. Their identity
contains the SHA-256 of the exact offline `plan` stdout (including the final
newline), selected market source, and every execution limit and drain-policy
argument. The plan digest is calculated from the already validated retained
plan, with the same encoder as the offline command; it does not reread a
mutable configuration or strategy path.

An independent read-only reviewer, `scripts/review_futures_demo_operator.py`,
accepts independently selected plan/report SHA-256 values, an externally
observed process exit status, and the previously authorized invocation limits.
It reconstructs the strategy, dispatch configuration, and owner digests
from the plan's canonical decimals and domain-separated encodings. It rejects
unknown/duplicate JSON fields, malformed or oversized files, unselected
artifact bytes, inconsistent roles/identity/limits, counter overflows and
impossible accounting, invalid pending-order snapshots, contradictory drain
and release state, and inconsistent exit status.

For example, given previously recorded synthetic artifacts and independently
selected values, the offline review invocation has this form:

```sh
python3 scripts/review_futures_demo_operator.py \
  --plan plan.json --plan-sha256 "$SELECTED_PLAN_SHA256" \
  --report execution.json --report-sha256 "$SELECTED_REPORT_SHA256" \
  --observed-exit-code "$OBSERVED_EXIT_CODE" \
  --duration-seconds 60 --drain-seconds 20 \
  --max-orders 2 --max-market-events 100 \
  --market-source direct --drain-policy observe-only
```

For loopback relay selection the independently authorized relay port is also
required. A successful review means only that the selected local artifacts
are mutually consistent. A consistent failure or armed-retained report still
passes **review**, with its actual outcome and recovery requirement explicit.
The reviewer never changes the files, reads credentials, opens a database,
connects to the venue, grants ownership release, authorizes automatic restart,
or claims authenticated demo qualification. Missing/truncated reports and
unknown report versions are refused rather than inferred from exit status.
Independent authenticated account/order/market evidence remains necessary
before completing #825; this is not a signature or proof of execution.

The unit suite covers fourteen positive and negative test groups and runs in
CI without external connectivity:

```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts \
  -p test_review_futures_demo_operator.py -v
```
