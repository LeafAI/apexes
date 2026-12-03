"""Exact row-level contract for the fixed synthetic fencing qualification."""
import hashlib
import json

SCOPE = "00000000-0000-0000-0000-000000000001"
RACE_SCOPE = "00000000-0000-0000-0000-000000000002"
OWNERS = [f"00000000-0000-0000-0000-{n:012d}" for n in range(10, 14)]
OPS = [f"00000000-0000-0000-0000-{n:012d}" for n in range(20, 26)]
DIGESTS = [hashlib.sha256(f"synthetic-{n}".encode()).hexdigest() for n in range(8)]


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def canonical(value):
    # JSON representation distinguishes True from 1 and rejects NaN.
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def exact(actual, expected, reason):
    require(canonical(actual) == canonical(expected), reason)


def rows(scope, epochs, entries, active):
    """Construct only known synthetic rows, never infer expected data from SQL."""
    owner_rows = [{"scope": scope, "epoch": epoch, "owner": OWNERS[owner],
                   "witness": DIGESTS[7]} for epoch, owner in epochs]
    entry_rows = []
    prior = DIGESTS[0]
    for sequence, (epoch, index, operation) in enumerate(entries, 1):
        entry_rows.append({"scope": scope, "sequence": sequence, "epoch": epoch,
                           "operation": OPS[operation], "prior_digest": prior,
                           "digest": DIGESTS[index]})
        prior = DIGESTS[index]
    epoch, owner = epochs[-1]
    return {"head": [{"scope": scope, "epoch": epoch, "owner": OWNERS[owner],
                      "sequence": len(entries), "digest": prior, "active": active}],
            "ownership": owner_rows, "entries": entry_rows}


def expected_history(owner_index, append_index, race_appended):
    require(type(owner_index) is int and owner_index in (1, 2), "invalid activation winner")
    require(type(append_index) is int and append_index in (2, 3), "invalid append winner")
    require(type(race_appended) is bool, "invalid freeze race outcome")
    ownership = [(1, 0), (2, owner_index)]
    entries = [(2, 1, 0), (2, append_index, append_index)]
    return {
        "genesis": rows(SCOPE, [(1, 0)], [], False),
        "activated": rows(SCOPE, ownership, [], True),
        "first_append": rows(SCOPE, ownership, entries[:1], True),
        "after_rollback": rows(SCOPE, ownership, entries, True),
        "frozen": rows(SCOPE, ownership, entries, False),
        "restored": rows(SCOPE, ownership, entries, False),
        "reactivated": rows(SCOPE, ownership + [(3, 3)], entries, True),
        "final": rows(SCOPE, ownership + [(3, 3)], entries + [(3, 4, 4)], True),
        "freeze_race": rows(RACE_SCOPE, [(1, 0), (2, 1)],
                            [(2, 5, 5)] if race_appended else [], False),
    }


def validate_history(history, owner_index, append_index, race_appended):
    exact(history, expected_history(owner_index, append_index, race_appended),
          "synthetic ownership or checkpoint history differs")


def check_phase(cluster, snapshot, history, name, expected, scope=SCOPE):
    observed = snapshot(cluster, scope)
    exact(observed, expected, "unexpected synthetic phase: " + name)
    history[name] = observed
