# Loopback REST / durable OMS integration qualification (#825)

The offline orchestrator scenarios in #859 use symbolic external outcomes.
This increment covers the real gateway and writer boundary with an isolated
PostgreSQL schema, a separate least-privileged runtime login, a numeric
loopback HTTP mock, and a bounded in-process private observation channel.
It uses the actual product owner, startup validation, pre-submission
baseline and OMS preparation, signed request construction, account and
order reconciliation, fill prefix commit, projection and sealed terminal
receipt path. No venue credentials or public network access are needed.

The fixture host and HTTP client override are compiled only for in-crate
unit tests. No CLI/configuration/environment transport override is added;
non-test builds continue to use the fixed HTTPS demo host, fixed private
WebSocket constructor, disabled redirects/retries/proxies and existing
risk policy. Shared private startup helpers preserve the original order:
verify lease, establish private pump, double-observe flat inventory. The
fixture supplies a synthetic pump only inside its test module. It does
not exercise the real WebSocket transport or authenticate the exchange.

The fixture validates HMAC signatures and API-key separation for public
and private requests, captures exact client UUID on the single POST,
serves stable order snapshots and bounded trade histories, and rejects
unrecognized routes. The privileged test role provisions only a unique
canonical test schema. Its runtime login receives only the same column,
sequence and read grants as the production ownership admission checks.

Six scenarios are run serially against PostgreSQL in CI:

- Partial trade prefix followed by complete terminal receipt, preserving
  original fill IDs, realized PnL and wallet/position reconciliation;
  a replay returns no new fills or terminal receipt.
- Ambiguous POST and cancellation HTTP responses require positive order
  lookup, never a repeat mutation; a flat armed session remains unresolved.
- Changed committed trade prefix refuses the terminal proposal, retaining
  the original durable history and stopping the session.
- Changed terminal wallet refuses sealed receipt after durable commit;
  the original owner marker and pending identity remain unresolved.
- Staged private account evidence blocks dispatch until processed, without
  arming or sending an order prematurely.
- Expired/stopped decisions never arm or send; a genuinely never-armed
  read-only release returns the original owner to idle and permits the
  next epoch under the same owner.

Run `cargo test --locked -p apexes-gateway-binance --lib durable_fixture --
--ignored --test-threads=1` using only a disposable PostgreSQL instance
with role/schema creation permission (same test URL variable as OMS CI).
The test provisions and cleans up its own schema and role. No production
or real demo credentials may be used. This is synthetic local integration
qualification, not authenticated exchange end-to-end qualification.
