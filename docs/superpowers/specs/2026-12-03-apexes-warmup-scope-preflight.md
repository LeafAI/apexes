# F04.05 — Retained observation scope preflight

Opening and boundary timing-export readers validate the independently supplied scope shape before file access. Receipt construction uses the same bounded scope validator, with unchanged scope semantics: nonempty, at most 128 distinct venue/symbol pairs, symbols of 1–128 bytes without control characters. The selected receipt and canonical digest must still match the complete retained observations; a well-shaped scope is not evidence of correct scope or source completeness. The source-pinned warm-up regression confirms duplicate scope refusal even when the candidate file and script do not exist. No checkpoint, ledger, or startup authority is established.

The engine timing-export reader now uses the same scope validator. A separate boundary reader regression distinguishes malformed scope from missing file errors while keeping the original independent identity and digest requirements.
