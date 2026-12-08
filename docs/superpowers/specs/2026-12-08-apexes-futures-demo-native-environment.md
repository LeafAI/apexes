# Action-scoped native launch environment (#825)

The staged launcher and the trusted-source manifest-pinned route share
the same native environment policy. The explicit native product
selector applies that policy before starting its selected launcher,
so older trusted staged launchers do not receive broader ambient
credentials through that route. Direct launch from a previously
installed older package still requires a freshly reviewed stage.

## Native action permissions

The native child receives only the explicitly selected role variables
needed by its action. These are environment permissions, not
authorization to execute an action:

| Action | Dedicated database URL | Dedicated demo API key and secret |
| --- | --- | --- |
| plan, prepare-execute | none | no |
| inspect-db migration | migration | no |
| inspect-db runtime | runtime | no |
| provision, inspect-local-archive, preserve-local-archive, inspect-finalized-archive | migration | no |
| check-runtime, inspect-recovery | runtime | no |
| observe, execute, audit-recovery, audit-recovery-income, audit-recovery-history, audit-recovery-flat, reconcile-terminal | runtime | yes |
| audit-archived-flat, finalize-archived-flat | migration | yes |

Migration uses APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL; runtime uses
APEXES_FUTURES_DEMO_DATABASE_URL. Venue actions use only
APEXES_FUTURES_DEMO_API_KEY and APEXES_FUTURES_DEMO_API_SECRET.
An additional APEXES_FUTURES_DEMO_RELAY_TOKEN is permitted only for
execute with an explicit loopback-relay market source and valid relay
port. The same scoped selection applies to the source product route.
Direct execution, offline preparation and runtime preflight do not
receive the token, even if they select relay in the offline contract.
Missing, malformed or repeated selection options cannot expand the
relay credential permission; native CLI admission remains mandatory.
The launcher does not infer missing values, substitute other role
credentials, use generic DATABASE_URL or Spot credentials, or contact
an exchange itself. The native CLI still checks the explicit
configuration, selected identity, owner, plan and applicable contract
and confirmations.

The remaining allowlist is basic OS context (home, path, user,
temporary directory, standard locale and time zone). Explicit
SSL_CERT_FILE and SSL_CERT_DIR settings are retained for database
or venue actions; standard HTTP(S)/ALL/NO_PROXY settings are retained
only for venue-capable actions. They are not a venue authorization
or an alternative endpoint selection mechanism. RUST_BACKTRACE is
set to zero. Unknown application tokens, generic or other product
credentials, agent sockets, interpreter hooks, loader overrides,
build flags and other arbitrary inherited variables are excluded.

Use a trusted shell, interpreter, reviewed launcher and owner-controlled
installation. The policy controls the native child environment; it
cannot sanitize a process which started before the launcher, protect
against malicious same-user code, attest the caller's environment,
or stop the operating system from accessing files.

## Database connection defaults

SQLx applies PostgreSQL environment defaults before parsing the role
connection URL. Ambient connection, credential, session-option and
TLS defaults are therefore refused for database actions, including
PGHOST, PGHOSTADDR, PGPORT, PGUSER, PGDATABASE, PGPASSWORD, PGPASSFILE,
PGOPTIONS, PGSSLMODE and certificate/service settings. Even an empty
selected default must be unset. This deliberately avoids silently
discarding a setting such as PGSSLMODE=verify-full and weakening
the intended TLS policy.

Before launching, select an explicit role-specific connection URL
with the intended host/socket, port, role, database, canonical search
path and appropriate TLS settings, using absolute certificate paths
where needed. Inspect the actual connected identity independently.
The native launcher does not validate the URL's TLS settings itself
or independently verify physical server identity. SQLx may still use
its normal home-directory password-file lookup when the selected URL
does not supply a password; use a trusted dedicated runtime account
and local credential configuration. Never rely on an unrelated
administrator or generic environment credential.

Keep the administrator's separately configured psql environment in
its own command context. Do not export the bootstrap or grant
administrator's PostgreSQL settings into native database actions.
The portable read-only setup check applies the same ambient-default
refusal before creating an output directory or starting a subprocess,
and retains the explicit TLS trust context. Offline plan and
preparation discard the ambient PostgreSQL defaults without connecting.

The explicit source Cargo build route retains its historical build
environment semantics and action-specific demo credential filter.
This change hardens native deployment, not arbitrary compiler,
developer-shell or direct raw-binary invocation environments.

## Qualification

The policy tests enumerate every native action and each inspect-db
role independently. Real staged synthetic child processes record the
actual inherited environment through direct, trusted-source and
both native product routes. All reject incorrect role selection or
ambient PostgreSQL settings without starting the selected executable.
Tests verify exact argument, working directory, exit status and
stdout/stderr preservation; no credentials are included in launch
diagnostics. Linux and both macOS CI jobs execute these regressions.

The disposable PostgreSQL test additionally uses the compiled native
operator with both dedicated URLs in the caller, confirms actual
independently selected role identities through each route, refuses
missing role URLs without generic fallback, refuses ambient defaults,
and verifies unchanged owner state and ACLs. Offline plan bytes must
remain identical even under ambient database settings. The actual compiled CLI also verifies missing/invalid relay-token refusal
and valid-token progression to the missing-runtime-URL guard through
each native entrypoint and after macOS artifact reinstall. This does
not connect to the relay, database or venue. No actual
venue access or authenticated demo qualification is claimed.
