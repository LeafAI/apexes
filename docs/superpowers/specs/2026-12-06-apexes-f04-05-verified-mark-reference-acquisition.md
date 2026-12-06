# F04.05 — Verified HTTPS mark-price reference acquisition

## Scope

Add a direct Binance USDⓈ-M `markPriceKlines` acquisition path for each funding boundary. It builds the exact two-candle, one-minute query, uses reqwest/Rustls with standard certificate-chain and hostname verification, disables redirects and environment proxies, requires the exact requested URL and HTTP 200, enforces a 20-second timeout and a 1 MiB streamed-body limit, and retains the peer leaf certificate DER with a SHA-256 commitment. A high-level helper fetches the funding-rate page plus every required reference, reusing one verified client for sequential reference requests and capping each batch at 64 observations.

## Retained evidence

Reference receipts gain optional TLS DER, certificate digest, and versioned acquisition-method fields. Legacy caller-supplied reference receipts remain readable with all three fields absent. If present, certificate bytes and digest must occur together, the DER is bounded to 64 KiB, the digest must match, and only the verified-Rustls acquisition identifier is accepted.

## Trust boundary

The acquisition call relies on Rustls chain and hostname verification and rejects redirects and ambient proxies. Retained certificate bytes support later audit but cannot independently prove the original handshake happened or was verified, nor prove venue authorship or response completeness. The existing two-candle comparison remains a reference consistency check, not a cryptographic exchange attestation. No signed source attestation, pagination completeness, startup authority, or live-order permission is added.

## Verification

Tests cover canonical URL construction and reject malformed symbols, query injection, and non-boundary timestamps. Batch tests reject empty, oversized, duplicate, and non-Binance policies before network access. Receipt tests cover backward-compatible legacy decoding, paired certificate metadata, digest mismatch, unsupported acquisition versions, certificate-size bounds, and complete verified-transport qualification across the funding-rate receipt and all reference receipts. Existing exact candle-window, endpoint, digest, and settlement-price range tests remain in place.
