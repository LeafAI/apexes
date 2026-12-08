# Currency-scoped margin capital context (F04.03)

The strategy's read-only margin-capital observation describes the
session's **local currency-keyed ledger**. It is not an exchange
balance, margin admission decision, FX valuation or free collateral
calculation. In particular, a balance keyed by USDT cannot fund a
USDC allocation merely because both are stablecoins.

For a uniquely resolved configured perpetual event instrument, use its
explicit quote currency as the allocation denominator. The symbol-keyed
position map is resolved against the same configured instrument universe
as the event. Do not derive currencies from native ticker suffixes.

| Field | Meaning |
| --- | --- |
| quote_currency | Selected explicit configured ledger denomination |
| allocation_scope | Drift string configured_ledger_quote_currency |
| total_allocated_margin | Sum of active managed positions in that quote only |
| scoped_positions | Count of active managed positions in that quote |
| other_quote_positions | Count of active managed positions in other known quotes |
| event_allocated_margin | Allocation for the event position, or zero when flat |
| ledger_balance | Exact selected currency balance, or null if missing |
| unallocated_quote | Positive part of balance minus selected allocations, or null |
| allocation_shortfall | Positive part of selected allocations minus balance, or null |

These quantities describe the currency-keyed session ledger. Positions
with the same configured quote can share the ledger denominator even
across venues; this is not a claim of pooled collateral at those
exchanges. No conversion or inferred exchange settlement asset is
performed. Spot positions with no margin do not contribute.

Refuse the aggregate if active position metadata is missing or
ambiguous, its symbol disagrees with the ledger key, margin management
is unresolved, a non-perpetual position carries margin, the configured
perpetual quote is invalid or absent, the allocation is negative, a flat
position has orphaned margin, or arithmetic overflows. Explicit zero
allocation on a managed active position is not mistaken for a missing
position. An absent quote balance never becomes zero or another
currency's balance. A negative selected ledger balance remains refused.

The existing local cross-margin ratio uses aggregate ledger equity and
cross maintenance requirements. For a mixed or unresolved denominator
or a nonzero balance in a different currency, the event-margin
projection leaves margin_ratio and its input_coverage unavailable.
Isolated position ratios remain local to the selected position. The
margin-capital input_coverage is maintenance-input coverage for that
event, not proof of coverage of every allocation or currency.

This changes the read-only strategy projection only. It does not change
the execution ledger, liquidation engine, risk limits, account
reconciliation, or authority to submit orders. Actual live account
capital and margin qualification remains outstanding.
