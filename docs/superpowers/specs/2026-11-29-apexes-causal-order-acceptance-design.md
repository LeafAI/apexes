# F04.05 — Causal order-acceptance and limit-counter qualification

## Contract

Capture the actual registered on-order-accepted callback at each
direct or EMS parent return, after dispatch and before any subsequent
fill application. Retain the exact daily-limit input projection
(quantity and logical UTC callback time), original session-local intent
ordinal, returned identity and route, symbol, venue, asset class,
side, completed-observation ordinal and successful applied-fill prefix.
Do not infer a callback from terminal status. Absent risk dispatch
produces an explicitly empty sequence. Legacy captures remain readable
but cannot qualify the new sequence.

Validate canonical bounded encoding, unique returned identities,
strictly increasing intent ordinals, nonregressing observation/fill
prefixes, positive quantities, exact callback logical time and selected
instrument scope. No change to callback invocation or admission policy.

Read accepted direct OMS intent ordinals under the same locked,
independently selected coherent journal inspection. Require complete
one-to-one equality of the retained callback identities and accepted
journal identities, plus exact quantity, venue, symbol, class and
side. Require that acceptance follows its market equity sample and
precedes the first applied fill for its own order. Refuse EMS parents
in this qualification, as the current coherent boundary excludes EMS.
Terminal rejected status is not the same as a refused submission.

The new read-only limit replay requires full historical offline
transition and independent equity qualification plus an independently
selected actual opening risk handoff. Qualify opening and closing
registration/configuration against the independent pristine candidate.
Independently apply the daily UTC rollover, saturating order count and
bounded checked quantity sum and compare exact closing limit slots.
No other risk slot is claimed replayed. No live checker is returned.

## Verification

The component test compares independently replayed counters to actual
built-in callbacks across UTC rollover and rejects altered, omitted
or reordered inputs. The PostgreSQL direct callback fixture now
retains an actual independently selected opening handoff, checks its
nonzero accepted callback before the supplemental fill, and runs the
stronger journal-bound counter qualification. Wrong handoff digest
and altered callback projection refuse. Exchange I/O remains mocked.

## Limits

This is a bounded local input projection for the built-in daily limits,
not complete arbitrary custom callback input or independent evidence of
sub-event causality. Journal binding verifies accepted identity and
quantity, not the exact within-event time of unrelated fills.
Accepted orders without this strategy callback (for example automatic
de-risking submissions) refuse the one-to-one qualification rather
than being silently counted. Unsupported monitor topology, EMS, ambiguous journal history and
legacy absence refuse stronger qualification. No production risk
restore, funding provenance or repeatable startup authorization.

## Verification results

Rust 1.99.0, locked dependencies: 244 OMS/EMS/live tests, 898
core/risk/research/engine tests and 27 Binance wiremock REST tests
passed (1,169 total, zero failures, four external ignored). Strict
workspace Clippy, formatting and diff checks passed; disposable
PostgreSQL stopped and removed. Full workspace build/test, independent
review, remote CI and real-service qualification remain outstanding.

## Next

Retain the exact actual in-trade risk fill callback inputs, including
the position and balance projections and applied-fill prefix at the
callback, with coverage of supplemental fills and pre-existing callback
limitations. Qualify circuit-breaker progression without inferring
latched trips from terminal order status or changing execution authority.
