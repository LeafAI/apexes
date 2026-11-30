# 1.2.1 — Eastmoney observed quote validation

Add a separate opt-in `fetch_observed_quote` and pure
`parse_observed_quote` API, without changing the legacy quote API or
activating its empty subscription. Require an SSE or SZSE venue
and exactly six ASCII digits. Bind the response f57 code to the
request. The exchange is request-bound through secid; the returned
code alone does not independently attest the venue.

Request f43/f44/f45/f46/f57/f59/f60/f86, bound each HTTP request
to ten seconds, require successful HTTP and rc=0 with data.
Use f59 as the decimal scale, bounded to Decimal's 28 places.
Require positive price fields and consistent daily open/high/low
and last price. Interpret positive f86 as a source Unix timestamp
in seconds, not local receipt time or a guaranteed trade timestamp.
Reject missing, malformed, overflowing or invalid fields rather
than constructing synthetic prices or timestamps.

## Evidence and limitations

On 2026-11-30 UTC, the racknerd runner queried the public
push2.eastmoney.com stock endpoint. The SSE request for secid
1.600000 returned rc=0, code 600000, f59=2, f86=1796026317
(08:11:57 UTC), latest 10.23, open 10.48, high 10.55,
low 10.10 and previous close 10.55. The retained fixture
transcribes returned JSON values from the runner's probe output;
it is not the original response bytes or an independent attestation.
The response did not include the requested bid/ask fields. A SZSE
request for 0.000001 returned HTTP 502; repeat requests for both
symbols returned HTTP 502. No fresh SZSE sample was obtained.

The offline regression uses the retained SSE values, checks dynamic
scale and refusal cases, and uses an explicitly synthetic SZSE
response with a wiremock HTTP scope/error regression. The provider
does not infer a trade from a latest price, manufacture bid/ask
sizes, or turn a daily quote into an interval bar. Provider-time
freshness, true bid/ask units, market-session handling, bounded
polling, throttling, reconnection and end-to-end event emission
remain open.

Verification: pinned Rust 1.99.0 formatting and diff validation
passed locally. Rust compilation/tests and strict Clippy depend on
hosted CI; independent review pending. No live order activity.
