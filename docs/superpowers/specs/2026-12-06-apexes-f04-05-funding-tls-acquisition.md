# F04.05 — Verified HTTPS funding acquisition

## Scope

Add an opt-in Binance USDⓈ-M funding-rate page acquisition path to the observed-funding policy. It constructs a canonical bounded query, uses reqwest/Rustls with normal certificate-chain and hostname verification, disables redirects and environment proxies, requires the exact requested response URL and HTTP 200, enforces a 20-second timeout and a 4 MiB streamed body limit, and retains the TLS peer leaf certificate in DER form with a SHA-256 commitment.

## Retained evidence

The source receipt includes the existing exact raw response and canonical policy digests plus optional TLS leaf DER, its digest, and a versioned acquisition-method identifier. Older caller-supplied receipts remain valid with these optional fields absent. The TLS evidence fields must be present together, bounded to 64 KiB, digest-consistent, and use the one supported acquisition-method identifier.

## Trust boundaries

Rustls verifies the HTTPS peer chain and hostname during acquisition; redirects and ambient proxy configuration are disabled to avoid silently changing the peer/path. The retained leaf certificate and response bytes permit later local audit, but cannot independently prove the original handshake occurred or was verified. The method does not provide a signed attestation, DNS/IP pinning, venue-signed data, pagination completeness, historical publication-time evidence, or protection against a compromised acquisition host. Callers must not infer full-range completeness from one page; the endpoint page limit is 1–1000. No live trading/startup authority is granted.

## Verification

Tests cover canonical URL construction and reject invalid symbols, query injection, reversed/negative time bounds and limits outside 1–1000. Receipt tests bind the leaf certificate bytes to its digest and acquisition version and reject modified, missing, or unsupported TLS metadata. Existing raw-response parser and durable-evidence tests remain in place.
