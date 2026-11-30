# Authenticated finalized DEX history route (1.1.2, #230)

Opt in on the existing shared gateway with `--dex-history-config PATH`.
The bounded JSON file (64 KiB) contains `protocol` (`"V2"` or `"V3"`),
`trade` (the exact `V3TradeConfig` from capture), `initial_anchor` (the
original `ChainBlockHeader`) and `batch_count` (1–1024). The protocol
values here follow the archive's case-sensitive identity encoding, not
the capture CLI's lower-case spelling. The ClickHouse endpoint is supplied
by `APEXES_DEX_CLICKHOUSE_URL`; grant read-only database access to the
existing archive table. No schema creation or archive write is performed.

Require an explicit gateway bearer token (at least 16 visible ASCII
characters) and `APEXES_GATEWAY_AUDIT_LOG` when enabled. The gateway reads
and validates the entire requested prefix at startup before connecting to
Binance or publishing its PID. Missing/conflicting records, invalid
configuration and bounded reader failure prevent startup. Prepared JSON
response bytes are limited to 32 MiB in aggregate, and are shared between
requests rather than re-serialized or re-fetched.

`GET /dex/finalized/{ordinal}` with `Authorization: Bearer ...` returns
JSON `{source_id,batch_index,batch_count,batch}` for zero-based ordinals.
The typed batch carries its original headers, anchor and normalized events,
including empty blocks and full Decimal precision. Missing ordinals return
404; unauthorized requests return 401. Responses are `no-store`, and
access decisions use the gateway audit log without recording secrets.
The configured immutable prefix is not refreshed until restart. Consumers
must check source identity and expected count across pages. It is not
proof of the archive tail or of upstream completeness.

No route is mounted by default. No Binance `/market` frame or network
header is changed; the DEX route has no Binance network header. This
increment provides finite historical routing only, not live DEX WebSocket
subscriptions or automatic history/live seam handling. The existing
ClickHouse fixture gate exercises the route against a real stored batch,
including authentication, exact decoded content, bounds and audit.
