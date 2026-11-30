# F04.05 cooperating EMS schema initialization guard

The shared execution-journal qualifier previously checked optional EMS
relations using to_regclass before locking existing tables. A cooperating
initialization in flight could leave both relations invisible and therefore
appear to be an empty history. An isolated PostgreSQL test reproduced
opening inspection success while an independent schema installation
transaction held the proposed advisory guard and created an uncommitted
parent relation.

Use a shared, schema-scoped advisory transaction guard in OMS before any
optional EMS relation lookup. Actual PostgresEms initialization obtains the
same guard exclusively before DDL and executes its complete migration in
one transaction. Both directions refuse immediately when the guard is
unavailable. Transaction completion releases the guard. Existing journal
relation locks and unsupported-history predicates remain in force. EMS
starts recovery/scheduling only after the migration commits. The guard is
separate from the owner lease and does not authorize startup.

The guarantee covers cooperating code using this lock namespace in the
same current_schema, not arbitrary external DDL, schema/search-path
reconfiguration or older programs that do not participate. Nor does it
prevent future legitimate execution after an inspection finishes.

## Verification

- Opening inspection regression: refuses in-flight uncommitted EMS DDL;
  succeeds after rollback, with zero durable claims.
- Actual EMS constructor regression: held shared guard refuses initialization
  before either table is created; release allows normal initialization.
- All nine EMS PostgreSQL integration tests, seven atomic live-trading
  tests and six opening tests passed locally (22 total).
- Strict all-target OMS, EMS and live-trading Clippy, format/diff checks passed.
- Further managed claim/publication schedules, migration failure rollback,
  hosted CI and independent review remain outstanding.
