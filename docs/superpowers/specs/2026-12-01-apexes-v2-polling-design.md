# Bounded finalized V2 polling (1.1.2, #230)

Expose an explicit V2TradePoller with the same configuration and batch
shape as V3. Use one shared canonical-range and metadata verification
implementation, selecting the exact swap topic and normalizer only by
constructor. Existing V3 API and error semantics remain unchanged;
no automatic ABI detection or fallback. Each batch is all-or-nothing:
an unsupported V2 flow or metadata mismatch is an error, not a skip.
Delivery preserves the caller anchor until the complete batch is
acknowledged, including empty blocks. No internal retry or persistence.

Requeried the retained Ethereum mainnet USDC/WETH V2 fixture at block
26529237 via publicnode: chain ID, current finalized tip, anchor and
block identity, exact block-hash filter response (one log, index 56),
and four EIP-1898 canonical metadata calls matched. The complete
response is retained as logs alongside the original selected log.
This is provider-attested evidence, not independent log completeness.

Mock replay tests check exact filter and metadata calls, valid trade,
ack refusal/retry with stable identity, and refusal of bad decimals.
No continuous subscription, automatic reconnect, durable sink, or
production qualification; the parent feature stays in progress.
