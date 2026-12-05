# F01.2.1 — Selected Eastmoney price-field diagnostics

## Scope

The prior campaign and timing reviewers establish selected-byte integrity,
recorded source timestamp relations, timing and failure diagnostics.
This companion offline review examines the already observed baseline price
fields of the same explicitly selected windows. It never fetches data,
requests additional fields, rewrites source records, emits market events,
or changes source acceptance policies.

Use an independently selected manifest and its original SHA-256 digest:

```bash
python3 -B scripts/review_eastmoney_prices.py evidence/campaign.json \
    --sha256 "$EXPECTED_CAMPAIGN_SHA256"
```

The existing campaign reviewer pins the manifest and all selected window
descriptors before validation and checks their exact digests and identities
again after the calculations. Only canonical sustained baseline receipts
with the existing exact two-scope sampling contract are accepted.

## Exact normalization

For each successful response, retain the selected receipt's body digest,
sample, recorded receive clock, source timestamp, and raw integers. The
existing parser has established positive bounded integer values and the
scale in 0..28. Interpret the observed baseline fields using the recorded
scale, as raw integer times ten to the negative f59. Use integer
arithmetic with a common 28-place unit, not binary float or a rounded
decimal context.

| Observation | Source field |
| --- | --- |
| Last | f43 |
| High | f44 |
| Low | f45 |
| Open | f46 |
| Previous close | f60 |

Equivalent rescalings remain distinct raw observations but do not imply
normalized price movement. Display exact canonical decimal strings,
including signed differences down to one unit at scale 28.

## Transition eligibility and diagnostics

Compare consecutive successful observations separately for each of the two
scopes and separately within windows and across adjacent window boundaries.
For each transition retain the source timestamp relation, raw and normalized
endpoints and number of intervening recorded failures within the same
window. Across windows this failure count is unknown, never zero by
default. Reconcile the numbers of success/advance/duplicate transitions
and boundary relations with the existing campaign review.

Directional price diagnostics apply only to strictly advancing source
timestamps in the same recorded UTC+8 date bucket. Compute the bucket as
floor((source timestamp + 28800) / 86400); it is a numeric day index,
not a verified exchange trading session. For those eligible transitions,
report exact per-field differences, last-price direction and flags for
high decreasing, low increasing, opening price changing and previous
close changing. These flags describe potentially inconsistent retained
observations; they are not grounds to invalidate a previously qualified
baseline receipt and do not establish causes.

For duplicate, conflicting or regressed source timestamps, or an advancing
timestamp in a different date bucket, retain endpoints but do not infer
directional price deltas or same-date consistency flags. Scale change and
normalized-price-change flags remain visible for all relations, including
raw equal-timestamp conflicts. Cross-window comparisons remain explicitly
separate even when their date bucket matches.

Aggregate exact class counts, direction counts, flags and sums of eligible
selected last-price differences separately for each scope and transition
category. These sums are descriptive selected differences, not returns,
continuous price paths or investment performance.

## Verification and boundaries

The deterministic tests include maximum signed-64-bit integer prices,
scale 28, equivalent rescaling, midnight boundary, all timestamp
relations, failed attempts, exact counts and digest/path refusal.
The normal CI runs the tests without contacting a market provider.

No exchange session calendar, corporate actions, tick/lot sizes, bid/ask,
provider authenticity, continuous coverage, live reconnection or executable
market event is qualified. There is no deployment authorization. Issue
#231 remains in progress; actual sustained acquisition remains separate.
