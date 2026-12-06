# Combined Futures demo ownership and OMS evidence (#825)

The ownership-only schema introduced by #836 intentionally refuses all
other relations. #837's independent order-history reader requires an OMS
schema. This batch joins those boundaries without treating arbitrary
pooled OMS state as product-owned evidence.

Use provision_futures_demo_owner_with_oms to explicitly create a new
combined canonical schema. It must be empty; there is no silent upgrade,
adoption, reset or alternate namespace for an existing owner. The owner
row and all existing checksum-pinned OMS migrations commit in one
transaction under the owner and migration locks. Released migrations
remain byte-for-byte immutable. The separate migration principal must
provide the independently pinned database identity.

Use FuturesDemoOwnershipLease::claim_with_oms with the separately pinned
runtime identity. Grant the reader SELECT on the combined OMS tables
and SELECT plus column UPDATE(epoch,phase,session_id) on the owner row.
Grant no OMS table or column DML, sequence privileges, ownership, schema
creation or elevated roles. The legacy owner-only API continues to
refuse a combined schema. The combined reader verifies the exact table
and sequence inventory, migration checksums, existing OMS schema checks,
reader grants and absence of any Spot, parent, capital, or unrelated
checkpoint history. A fresh idle claim requires empty order and fill
history; an armed session is never silently reset.

The actual locked connection provides read_oms_order_evidence for an
armed combined reader. It checks the lease before and after the same
repeatable-read order/fill prefix query used by the independent reader.
The durable scope is restricted to the selected Binance USDT perpetual,
explicit owner margin terms and native orders; foreign rows and
reservation/parent state are refused. Errors and canceled reads poison
the lease. The gateway's reconcile_private_order_owned selects this
source before and after authenticated REST, checks the owner/config
identity and refuses an unarmed lease. The older unbound reader remains
a read-only diagnostic API, not live execution authority.

This is a combined storage and read-only reconciliation boundary. It
does not grant execution DML, commit new order/fill evidence, authorize
an exchange order or permit recovery of an unresolved session. The next
batch must add carefully scoped transactional execution persistence and
bind settled account observations to the committed trade history. No
existing Spot launch or storage behavior is changed.

Local PostgreSQL smoke verification extracts and executes the immutable
DDL statements in a rolled-back test schema, checks the actual catalog
relation set and read-only grants, and proves rejection of a column
UPDATE grant and legacy inventory. Rust unit and ignored PostgreSQL
integration tests cover fresh provisioning, exclusive combined claims,
no implicit upgrade, poisoned handles, nonempty history and exact
lease-bound order evidence. Authenticated demo access remains separate.
