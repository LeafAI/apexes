# Alpaca retained-row adjacency timing (#236)

The selected cadence reviewer extends its receipt-local observation
diagnostics with two different adjacency relations. The input rows and
their original ordering remain unchanged, including repeated trade
identifiers. Each admitted epoch defines a separate elapsed origin.

## Global adjacency

For every consecutive pair of retained rows, classify its ordered
symbol pair (AAPL/AAPL, AAPL/IBM, IBM/AAPL or IBM/IBM). Accumulate the
exact elapsed-gap count, sum, minimum, maximum and existing fixed
nanosecond histogram for that pair. All four distributions reconcile
with the original global distribution, including every bucket and
extremum. Their counts reconcile with the existing pair inventory.

## Same-symbol adjacency

Within each symbol, two consecutive rows of that symbol may have other
symbol rows between them. Record the exact intervening retained-row
count; zero means direct adjacency in the global series. Report count,
sum, minimum, maximum, zero and positive counts. Empty groups have
null extrema. This inventory is a row count, not a time distribution.

Partition each same-symbol elapsed gap by direct/interleaved class
and source timestamp direction (regressed, equal, advanced). These
six distributions reconcile with the original same-symbol gap
histogram and elapsed/source-order counts. Direct gaps also reconcile
exactly with the corresponding diagonal global symbol-pair
distribution. Equal elapsed timestamps do not imply equal source
timestamps. The interleaved gap includes the elapsed time between
the two same-symbol endpoints, not just the time spent on other rows.

## Receipt and campaign boundaries

The diagnostic uses bounded counters and the latest row per symbol;
it does not retain additional row arrays. Merge the existing
distributions across selected epochs, never connecting their endpoints
or comparing elapsed origins. Refused and empty observations do not
create pairs. The selected-byte closure and existing admission
contract remain unchanged. No trade identifiers or absolute source
times are emitted.

These observations do not establish source loss, exchange inactivity,
transport latency or a representative arrival process. Genuine API
access and production qualification remain open.

Run:
```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p 'test_*alpaca*.py'
```
