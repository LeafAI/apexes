# Offline Futures demo recovery evidence (#825)

An interrupted or armed owner remains durably unresolved. This inspector
does not acquire a new epoch, set an idle marker, change orders, send an
exchange request, or permit resumption. It takes the canonical exclusive
advisory lock (a cooperating active session causes Busy), verifies the
independently pinned database identity, exact relation and migration
inventory, writer role grants and owner identity, then obtains two matching
repeatable-read read-only snapshots. Recheck database, lock, role, schema
and owner marker before returning. An administrator or noncooperating
writer is outside the advisory lock protocol.

Read at most 1000 native orders and 10000 fills. Terminal delivery
sequences define order chronology; at most one unfinished order may be
last. Validate every complete durable prefix and fill identity, position
direction, reducing quantity, exact realized PnL, USDT fees, limit price,
trade ordering and cumulative signed quantity. Missing PnL is a refusal,
never zero. Uncertain/prepared orders with no exchange ID remain pending;
a flat journal does not imply a flat exchange. The inspector exposes the
original marker, pending identity, aggregate quantity/PnL/fees and exact
order evidence to subsequent audited recovery work. It does not recover
remote execution or prove that no order reached the exchange.

Operator invocation:

    scripts/inspect-futures-demo-recovery.sh \
      CREDENTIAL_SHA256 CONFIGURATION_SHA256 DATABASE_SHA256 \
      BTCUSDT 2 isolated 100

Set APEXES_FUTURES_DEMO_DATABASE_URL independently to the dedicated
writer role and canonical schema. The digests must be the original
independently verified values (configuration digest includes risk limits).
No generic database URL or Spot credential fallback. Output contains
private order identities and quantities; protect it. A successful
report has exchange_verified=false and resume_authorized=false.
The script cannot reset any owner marker.

Full authenticated exchange reconciliation across a lost stream,
persistent recovery baseline and explicit safe finalization remain
necessary before a new session is allowed. Offline Rust unit/PostgreSQL
tests exercise the exclusive lock, unchanged original marker,
unknown submission identity, exact committed fill projection, missing
PnL, unsafe grants and invalid terminal sequence. Local checks do not
establish authorized demo connectivity.
