# Gateway access audit (11.2, issue #245)

Opt-in APEXES_GATEWAY_AUDIT_LOG opens an append-only JSONL file before
connecting upstream. Refuse startup if the configured path cannot be
opened. Existing router constructors remain compatible and do not
enable audit. Preserve the market and metrics bearer policies, including
public market mode and absent metrics route. Health remains public and
outside audit scope.

For each matched market or enabled metrics request, record only a fixed
route label, fixed actor label (market-shared, metrics-shared, anonymous
or denied), authorization decision and HTTP response status. A successful
upgrade is an HTTP handshake, not evidence of a completed WebSocket
session or delivered events. Never record raw credentials, fingerprints,
query strings, user-controlled paths or header values. Denials retain the
existing 401 challenge. Audit writes run in a blocking task and are awaited
before returning the response; failures are traced by AuditLog::record
and do not change the existing authorization policy. No fail-closed audit
guarantee, per-user identity, per-instrument policy, session-lifecycle
audit, token rotation or TLS is claimed. High scrape/request volume can
increase latency and disk usage; leave disabled unless operationally
managed, restrict directory/file access and monitor failures and capacity.
