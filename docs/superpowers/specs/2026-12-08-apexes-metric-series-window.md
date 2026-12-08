# Comparable scrape-interval telemetry (#271)

The native monitoring wall previously subtracted aggregate submission
counters, which could conceal an individual outcome-series reset. It
also displayed lifetime error percentages and histogram quantiles next
to interval throughput. The new projection admits selected process
metrics by their exact family and label identity, then compares two
consecutive successful scrapes.

## Selected exposition admission

The authenticated endpoint remains the same bounded `/metrics` scrape.
Selected metric families require their native producer's exact label
shape: order outcome, REST status class, stream family, histogram bound,
or unlabelled scalar. Duplicate series, unknown selected outcome/class,
nonfinite or negative observations, nonintegral counts, counts beyond
exact f64 integer range, invalid binary gauges and malformed selected
samples refuse the scrape. Family label values and cardinality are
bounded; the existing 2 MiB response bound remains. Unselected metrics
are not interpreted, so signed equity and realized P&L do not invalidate
an otherwise usable telemetry response. HELP text alone does not attest
an observed zero. No embedded URL credentials or transport URLs appear
in errors. Authorization and no-redirect policy remain unchanged.

## Independent comparable intervals

Each interval requires consecutive admitted scrapes with a positive
monotonic elapsed time no greater than six seconds. Any failed scrape
invalidates the baseline, so the next successful observation has gauges
but no derived interval metrics. For order/REST vectors the exact same
series membership and nondecreasing values for every constituent series
are required. A reset, removed or newly materialized label invalidates
that family until a fresh comparable pair exists. Other valid metric
families remain available. Known zero deltas mean zero throughput; an
empty denominator means unavailable error percentage, not zero errors.
Order and REST error percentages use each family's interval counts and
not the process-lifetime totals.

A submit-latency histogram requires a count, numerically unique positive
bounds, an infinite final bucket equal to count and nondecreasing
cumulative bucket counts. Its interval requires matching bounds and
nonnegative, nondecreasing bucket deltas with final delta equal to the
count delta. The p95 is the upper bound of the first interval bucket
meeting the 95% rank, not an interpolated quantile. Zero observations,
a reset, incomparable layout or an infinite selected bound are
unavailable. Reconnects and rate-limited counts remain cumulative gauges
of process counter values. All these values are read-only.

The wall explicitly labels interval error and latency metrics. Scope
coverage remains per metric; worst individual session values are not
pooled fleet statistics. Scrape completion times approximate observation
windows; the process exporter is not an atomic snapshot, and a restart
whose counters all exceed previous values cannot be proved absent.
There is no process-identity or upstream completeness attestation,
no physical display qualification and no trading authority.

## Verification

Tests cover constituent reset despite growing aggregate, changed labels,
known zero versus unavailable, interval versus cumulative errors/p95,
invalid delta and histogram layouts, malformed selected metrics, signed
unselected gauges, future and overlong timestamps, credential refusal,
real loopback HTTP failure and next-pair recovery, and existing headless
wall/coverage regressions. Full hosted workspace CI and actual live
multi-screen review remain separate.
