# Explicit startup-only named control credential rotation (#245)

The named engine control identity identifies one actor and role in the
operator WebSocket status and audit trail. Previously replacing a
credential required an immediate cutover. This additive configuration
supports an explicitly selected overlap without creating a second
audit actor or independently granting a role.

## Configuration

The original APEXES_CONTROL_TOKENS name:role:token syntax and the
legacy APEXES_CONTROL_TOKEN contract remain unchanged. Primary names
and credentials must still be unique. Standalone engine startup may
also explicitly select APEXES_CONTROL_TOKEN_ROTATIONS with the
comma-delimited syntax name:token.

Each name must exactly match a primary named actor. The replacement
inherits that actor's existing operator or viewer role. Colons inside
the token remain part of the token, not a role selector. The shared,
anonymous and unauthenticated identities are not eligible. One
replacement per existing actor is permitted. A duplicate credential
against any original, legacy shared, or replacement credential is an
error. All existing token and actor bounds apply, with the combined
credential count limited to 512. Both original and replacement
credentials are accepted during the explicitly configured overlap.

There is no fallback on an invalid overlap: malformed, missing-primary,
non-Unicode, empty and oversized selections refuse engine startup,
including non-live modes. Unlike the existing legacy optional settings,
an explicitly present empty overlap is not treated as absent.

The engine retains credential digests and the unchanged identity and
role, not raw replacement values. The rotation specification is not
included in logs, status frames or audit records. Authentication
continues to compare the presented digest against every configured
entry and refuse ambiguous or duplicate Authorization headers. The
credential count includes each replacement; it is not an actor count.

The Compose engine service passes the optional variable from the
environment only when configured. Do not specify an empty default.
The supervisor's environment allowlist continues to exclude it,
just as it excludes ambient primary credentials; GUI-created sessions
retain their existing per-session credential model. The gateway's
single bearer credential contract is not changed.

## Operator procedure

1. Prepare an independently reviewed high-entropy replacement for the
   selected named actor using the existing secure secret delivery
   mechanism. Retain the original named configuration and role.
2. Arrange an authorized safe service maintenance window. Set the
   explicit overlap and start the engine with the original primary
   configuration. Follow existing live-session recovery and startup
   checks. The overlap alone does not authorize a trading restart.
3. Move authorized clients to the replacement; confirm their named
   role and read/control scope using the supported endpoint.
4. Promote the replacement to the original primary name and role and
   remove the overlap variable entirely. Start a separately authorized
   engine instance with the resulting configuration. Confirm removed
   credentials are rejected and the replacement still maps to the
   original audit identity.

No automatic generation, expiry, background refresh, secret store
write, restart, or rollback is performed. This is not zero-downtime
rotation or hot revocation. Existing WebSocket identities are admitted
at connection time; a process with the old configuration continues to
honor it until it is stopped. Independently ensure that no old instance
or upstream control endpoint remains accessible before considering
the old credential revoked. The overlap must not be used if the old
credential is suspected compromised; immediately revoke and use the
incident response procedure instead. Audit identity does not distinguish
which overlapping credential was presented.

## Verification

Security tests cover original and replacement roles, removal at new
startup, named and shared collisions, repeated replacements, malformed
and bounded inputs, duplicate headers, redaction and independently
spawned environment cases. The engine integration exercises real
loopback WebSocket admission, two viewer control refusals, replacement
operator control, unchanged audit names and rejection of removed
credentials by a separately constructed server. The supervisor test
verifies ambient rotation configuration is not inherited.

This qualifies startup admission and endpoint behavior only. No
production deployment, dynamic user management, gateway rotation,
per-instrument permissions, live restart authorization or in-place
session revocation is claimed. Issue #245 remains in progress.
