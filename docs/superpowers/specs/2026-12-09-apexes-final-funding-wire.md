# Exact historical final funding source qualification

The final historical funding-rate page previously used a permissive
Decimal parser, accepted positional struct rows, and could normalize
multiple reported timestamps to the same canonical settlement identity.
Share the existing strict plain-decimal and named-object decoder in core.
Retain the eight-hour Regular schedule, one-second timestamp tolerance,
symbol convention, row ordering and published_at=boundary model.
Reject duplicate canonical identities, out-of-range timestamps and
unsupported amounts before policy creation or receipt reconstruction.
The page must also fit the selected endpoint's declared row limit.

Independent reference candles require exact string OHLC values and both
open/close inside their positive high/low range for both selected minutes.
Only the first range qualifies the settlement mark. Retain exact bytes,
existing policy serialization/scale, hashes, endpoint semantics and
reference count. Valid retained fixtures remain compatible; malformed
legacy receipts now fail closed even if their raw digest is correct.

This strengthens retained historical evidence, not external
authentication, true publication time or proof of settlement. No
simulator cash, matching, admission, funding accrual or scheduling
changes. Real venue qualification remains outstanding.
