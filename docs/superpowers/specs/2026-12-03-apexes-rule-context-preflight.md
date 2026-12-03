# F04.03 — Historical rule context preflight

The native callback context rejects empty, oversized, whitespace-padded or control-bearing source identifiers and noncanonical SHA-256 strings before marking modeled rules as selected historical evidence. Re-selection evaluates the half-open interval again and downgrades expired or malformed provenance to modeled IOC rules without altering the constraints. Session-supplied rules cannot be upgraded. These checks enforce metadata consistency only; independent evidence verification is still required at the executor boundary. No live exchange authority is established.

Observed final funding now shares a source-label preflight between replay policy admission and callback context: nonempty, at most 256 UTF-8 bytes, no leading/trailing whitespace or control characters. Internal spaces remain supported. This intentionally refuses previously accepted malformed labels; no label proves venue authenticity, and settlement math is unchanged.
