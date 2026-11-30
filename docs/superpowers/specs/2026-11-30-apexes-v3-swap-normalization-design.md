# 1.1.2 — Explicit V3 swap normalization

The new opt-in pure normalizer accepts a resolved pool, caller-selected
base token (token0 or token1), a V3 Swap log and its block header.
Decimals refer to the selected base and quote, not to positional token
indices. The taker buys the base when the pool delta is negative, and
sells it when positive. Price is absolute quote amount divided by
absolute base amount, using checked Decimal arithmetic. Identity uses
the Ethereum mainnet transaction hash and log index, and event time
is the supplied block timestamp (never local receipt time).

Reject invalid pool/transaction/header identity, inconsistent block
height, incorrect topic count/signature/address padding, non-ASCII
or malformed five-word ABI data, invalid uint160/uint128/int24 padding,
zero or same-sign amounts, signed i128 overflow (including negative
values whose low half has positive sign), unsupported Decimal scales
and zero/unrepresentable prices. V2 has a different event ABI and is
not supported by this normalizer. Price is a Decimal approximation
to the rational exchange rate; no fabricated quantity or timestamp.

## Retained public evidence

On 2026-11-30 UTC, the racknerd runner queried
https://ethereum-rpc.publicnode.com using eth_chainId,
eth_getBlockByNumber("finalized"), eth_getLogs over the last 16
finalized heights, and eth_call token0/token1/decimals at the
selected block. The selected pool is
0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640. Its token0 is USDC
(6 decimals) and token1 WETH (18 decimals). The selected log is at
0x194c5cc, index 0x1f4. Its block hash agrees with the returned
header, its parent hash agrees with the preceding returned header,
and removed is false. The retained JSON fixture includes the source,
retrieval time, finalized tip, both adjacent headers, metadata and
raw log. No credentials or private exchange data were involved.

Independently decode the signed words as -1056276807 and
639651874232580124. With WETH as base, the taker sells
0.639651874232580124 WETH for 1056.276807 USDC, at approximately
1651.330746536566 USDC/WETH. Reversing orientation yields a buy.
The integration tests cover both orientations and refusal cases.

The evidence is a sample from one provider, not independent
attestation or complete-range verification. EthLog currently
discards blockHash and removed; the normalizer requires a caller to
verify canonical binding and token identity before use. It neither
retrieves logs nor proves their completeness. The subscription loop
remains disabled until bounded finalized-range polling, canonical
continuity, duplicate suppression, reconnect and end-to-end tests are
implemented. No live trading or runtime defaults changed.

Verification: pinned Rust 1.99.0 formatting and diff checks locally;
hosted Rust tests/lint pending.
