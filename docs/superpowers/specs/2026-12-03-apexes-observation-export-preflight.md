# F04.02 — Observation export input preflight

Both offline timing export commands now require bounded descriptor-validated regular input files and a separately chosen, nonempty, unique venue/symbol scope (at most 128 entries, bounded control-free symbols). Timer completed-turn, pending and supplemental modes reject malformed receipt metadata before opening the large capture. The original market-observation receipt validation remains mandatory. These checks are structural only; each format still verifies its independently retained receipt against the complete canonical evidence and scope before output creation.

The CLI continues to refuse overwrites. No runtime callback, exchange timing or recovery authority is introduced. Parent directories remain trusted and these checks do not establish source completeness. Tests cover invalid scope, malformed receipt metadata with absent capture, and unsafe market observation capture leaves.
