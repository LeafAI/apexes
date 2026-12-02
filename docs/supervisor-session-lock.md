# Same-session lifecycle serialization

Issue #436 is a local process-supervision safety increment. A launcher
may be operating for many seconds before an engine writes its PID file.
A PID/port check alone cannot serialize two cooperating launchers, nor
prevent a simultaneous forget or stop while startup is in flight.

Each mutating session operation takes a nonblocking exclusive advisory
file lock at `~/.apexes/sessions/<session-id>.lock`. The launch validates
the request, obtains the lock and repeats preflight before any gateway,
config, token, PID or child-process side effects. Stop and forget also
hold the lock for their complete operation. A busy lock produces an
explicit retryable error, rather than waiting or overriding another
operation. Different session IDs have independent locks.

Lock files are empty, private regular files (0600). The inode is retained
even after forget: unlinking it while another descriptor may still hold
the lock could admit a second writer. The operation guard explicitly unlocks before closing the descriptor on
all ordinary return paths and unwind, including when a concurrent fork
has temporarily inherited the open file description. Read-only preflight
and discovery remain hints; they do not reserve a session.

This requires a trusted owner-controlled supervisor home on a local
filesystem that supports advisory locking, with all lifecycle writers
using the updated supervisor. It is not distributed account fencing,
an engine-lifetime ownership lock, or proof of PID identity. A supervisor
crash during startup can release the lock before the detached child has
published its PID. That recovery case, noncooperating processes,
cross-session gateway coordination and operator-approved respawn remain
out of scope. There is no automatic restart, exchange action or change to
order/shutdown policy.

The tests cover lock contention and release, independent IDs, invalid
lock file types/modes, refusal without process or secret side effects,
and concurrent same-ID launches using the existing fake engine/gateway.
The runner lacks a Rust toolchain; compilation, formatting and the real
fake-process integration tests require hosted CI.
