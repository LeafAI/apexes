# Alpaca selected collection admission coverage (#236)

The selected collection campaign reviewer now emits receipt-local admission
coverage from the already validated observation and startup records.

For each selected collection and epoch, it retains only ordinal-based
admission evidence, relative timings, attempt phase/outcomes, symbol
row counts, and terminal stop classification. It distinguishes first
attempt admission, admission after retry, local refusal before any
connection attempt, terminal attempt refusal, and exhaustion of the
transient retry budget. Zero-row admitted windows and refused windows
are separate support classes.

Retry transitions are counted only between consecutive attempts in the
same startup trace. The configured two- and four-second delays remain
separate. Excess over the configured delay is calculated from the
recorded monotonic end-to-start gap, not from wall-clock timestamps.
The diagnostic never joins the last attempt of one receipt to the
first attempt of another receipt.

Admission-stage and stream-stage limit/slow-client refusals remain
separate. The summary identifies unobserved classes and retry cases
rather than inferring outcomes for them. Epoch, attempt, admitted,
failure, refusal and per-symbol row totals are independently reconciled
against the campaign accounting. No source receipt or selection format
changes; the new diagnostic is an additive report section.

Run the tests without credentials:

```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p 'test_*alpaca*.py'
```

These synthetic selected-source tests do not establish live API
entitlement, actual reconnect behavior, rate-limit recovery, independent
provenance or representative probabilities. Receipt selection order
is not an authenticated execution timeline. Issue #236 remains open.
