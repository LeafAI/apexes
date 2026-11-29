# F04.05 — Sealed pre-event opening mark receipts

## Contract

A pre-event mark projection is historical inspection evidence,
not a runnable mark map, live initialization token, or risk
restoration permit. Select the opening collection receipt by
its independently retained SHA-256 and the exact original
recovery selection, instrument configuration and allocation.
Independently supply the selected OpeningObservationEvidence
and its exact pre-start completed records. Verify its owner,
checkpoint, scope, five-minute lookback and original observation
receipt before reconstructing any marks.

Share the existing isolated opening equity reconstruction with
the counterfactual preview. Require Binance Spot, unique
symbols and base assets, one common quote, bounded allocation,
history and numeric values. Do not infer marks from trade
prints or reporting prices. Enforce positive bounded prices,
source order and equal-time conflict refusal. Require complete
fresh mark coverage for every nonzero nonquote allocation at
the predecessor and again at opening collection completion.
Use the actual retained collection completion time, not
current wall-clock time during historical reinspection.

Seal version 1 under a separate digest domain with the exact
predecessor, owner, selected opening collection digest, full
instrument configuration digest, selected observation evidence
digest (which binds the exact record bytes), exact allocation
including zero rows, collection time, sorted nonzero equity
inputs, sorted mark source rows (asset, venue, symbol, price,
original source timestamp), and exact equity. Zero balances
do not require mark rows. Quote valuation is unmarked unit
pricing. The isolated calculation uses checked exact decimal
multiplication and addition.

Bound the canonical serialized receipt to 1 MiB. Require
create-new persistence and independently selected digest on read.
Reading checks canonical encoding, digest, bounded shape,
chronology and internally consistent inputs and total; it does
not independently qualify mark selection. Requalification
reconstructs the entire receipt from the original selected
collection, history and instrument evidence and compares
the entire sealed object. A valid alternative history with
different values cannot qualify the original selected receipt.

## Managed evidence

Extend the managed BNB/BTC/USDT no-order fixture. Independently
collected balances are 1 BNB, 4 BTC, 1000 USDT. Before the
one-time claim, seal the complete mark history (BNB 300 at the
checkpoint; BTC 100 ten seconds earlier) with equity 1700 USDT.
Verify every sorted input and mark provenance row, independent
digest, create-new collision refusal, altered receipt refusal
and historical requalification before and after the run.
Missing marks, stale-at-checkpoint marks, marks expired at
collection time, altered history bytes, a different valid
selected history, changed allocation, wrong collection digest
and incomplete instrument scope refuse the appropriate checks.

The actual managed cold run is unchanged. Its first equity is
1441 USDT; the separate existing first-sample preview is 1740
USDT after the actual BTC mark of 110. Actual cold risk progression
still refuses EquityMismatch. The acknowledged boundary and
one-time claim remain unchanged by inspection.

## Verification and limits

269 OMS/EMS/live-trading tests with disposable PostgreSQL, no
failures or ignored; strict workspace Clippy, formatting and
diff checks with Rust 1.99.0 locked. Existing managed fixture
extended, rather than adding a duplicate database test.
Mocked exchange and market evidence; full workspace build/test,
remote CI, independent review and real-exchange qualification
remain outstanding. Receipt sealing is integrity binding,
not exchange-source authentication, external funding proof,
current freshness or startup authorization. No runtime risk
mark seeding or application is implemented.

## Next

Independently requalify the sealed receipt within a receipt-bound
isolated seeded first-sample projection and apply only the
retained first observation to that isolated projection. Verify
exact first equity inputs and mark-source provenance, preserving
the separate actual cold sample and all startup authority gates.
