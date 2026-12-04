# 9.5 — Cached, paginated retained fill breakdown

Refs #270. The existing report view caches filtered row indices and
native fee totals, but a high-cardinality fee map could still produce
an unbounded number of labels per frame. This slice adds a bounded
descriptive grouping and pages the existing native fee totals.

## Selection and grouping

The breakdown uses exactly the same retained fill indices as the raw
fill table, including the current report, case-sensitive symbol
substring, optional side, and inclusive UTC sample window. Equal
timestamps remain included; duplicate fill rows are not removed.
There is no change to the report loader, receipt verification, filter
semantics, comparison eligibility or retained performance values.

Each group is keyed by the recorded venue, case-sensitive symbol,
side and optional recorded fee currency. Group order is stable:
explicit alphabetical venue order, symbol, buy before sell, and
unrecorded currency before recorded currencies in lexical order.
This order does not express a preference or investment ranking.
Each group includes row count and earliest/latest retained UTC
timestamp. The grouping is descriptive, not a full instrument key:
the retained row does not establish asset class, contract multiplier
or economic units. No aggregated quantity, notional, position,
cost basis or execution profitability is inferred.

Signed native fees, including rebates, are accumulated in retained
row order using checked Decimal arithmetic. An overflow is sticky
for that group, with an explicit unavailable status. A missing
currency has its own unrecorded status, not an assumed zero amount.
Other groups remain inspectable. A global fee overflow still refuses
the existing aggregate rather than presenting a partial global total;
the breakdown and raw fill table remain available.

## Bounded presentation

The breakdown is computed once with the existing immutable report
and filter cache key. Grouping uses borrowed keys during accumulation;
owned rows are retained only for distinct groups. Group cardinality
and fee currency cardinality cannot exceed the existing 100,000-fill
limit. The original native fee map is also projected into an indexed
sorted vector once per selection. Pages borrow at most 25 entries
from either vector directly; no per-frame scan, re-sort or skipping
through an unbounded list is needed. Page requests are clamped before
calculating offsets, including empty selections and extreme indices.

The UI exposes a collapsible group table, independent group and
native-fee navigation, explicit missing/overflow counts and
unchanged raw rows. Report or filter changes reset all three page
indices. The tables use a bounded horizontal scroll region for wide
content. Full selection grouping is still synchronous when the filter
changes; this is not an asynchronous query or a measured latency SLA.

## Verification

```sh
cargo test --locked -p apexes-ui --lib backtest_report::breakdown
cargo test --locked -p apexes-ui --test backtest_report
```

Unit regressions check all key dimensions, signed rebates, independent
overflow, duplicate timestamps, empty and extreme pages, and exact
coverage of 100,000 distinct synthetic groups. Integration regressions
compare actual selected retained rows to group counts and amounts,
inspect 2,000 distinct group/currency pages, exercise a headless
report render and verify group access when the aggregate fee summary
overflows. No external source, real execution or native display
performance qualification is established. Issue #270 remains in
progress.
