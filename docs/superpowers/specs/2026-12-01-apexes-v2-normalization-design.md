# Directional Uniswap V2 normalization (1.1.2, #230)

Decode Swap(address,uint256,uint256,uint256,uint256,address) with
indexed sender/to and exactly four unsigned ABI words. Accept only one
nonzero input and one nonzero opposite-token output; refuse ambiguous
multi-leg/flash flows, invalid topic/padding/identity, overflow and zero
price. Use caller-established token ordering (existing V3BaseToken
enum), checked Decimal scaling and pool-flow taker side. Preserve the
same Ethereum chain/transaction/log identity and block timestamp as V3.
No receipt time, guessed token order or float arithmetic.

Fixture: Ethereum mainnet publicnode RPC, finalized block 26529237,
Uniswap V2 USDC/WETH pair 0xb4e16d0168e52d35cacd2c6185b44281ec28c9dc.
Acquisition checked chain ID, finalized tip, adjacent parent, exact
blockHash eth_getLogs result and EIP-1898 canonical token0/token1 and
decimals calls. Retain response fields and metadata words in the
fixture. Independent Python Decimal arithmetic: WETH 0.002949523577358361
bought with 4.842477 USDC, price approximately 1641.782773724086.
Tests replay this evidence and invalid mutations, not a live endpoint.

Caller must verify canonical block-hash binding and token metadata.
This increment does not wire V2 into finalized polling, subscribe(),
reconnect, or a durable sink; no The Graph dependency or production
qualification claim.
