# Finalized single-pool V3 trade polling (1.1.2)

The opt-in V3TradePoller combines bounded finalized RPC range
acquisition and V3 normalization. The caller explicitly provides
symbol, pool, expected base/quote token contracts, decimals and
orientation. For each log-bearing block, four eth_call requests
verify token0/token1 and each token's decimals, using EIP-1898
blockHash and requireCanonical=true. A provider that cannot serve
that form fails closed; no height/latest fallback is used.
The full batch is returned only after all metadata and logs pass.
Empty headers remain in the batch. The next_anchor method provides
a candidate, not an acknowledgment: callers must persist accepted
data before advancing, and retrying an anchor can repeat identities.

On 2026-11-30 the racknerd runner successfully queried the public
Ethereum endpoint in the retained range fixture for both blocks'
metadata. All eight calls confirmed USDC token0 (6 decimals) and
WETH token1 (18 decimals). Retained metadata responses are replayed
with the existing finalized range fixture; a mismatch on the
second block must refuse the entire batch. This is provider-attested
evidence only, not proof of pool factory authenticity or log
completeness, and metadata is verified only for log-bearing blocks.
The caller must establish the trusted pool address and anchor.

No automatic retry, continuous subscription, durable cursor,
independent attestation or V2 support is claimed. Legacy subscription
and execution defaults are unchanged. Rust formatting and diff
checks pass locally; hosted Rust CI and independent review pending.
