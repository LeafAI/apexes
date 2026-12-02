# F04.02 — Explicit offline timer evidence export kinds

`apexes-timer-observation-timing --kind turns|pending|supplemental --capture <file> --receipt <file> --scope <file> --output <new-file>` selects the durable format and corresponding independently retained receipt. Omitting `--kind` preserves the original completed-turn format. Pending export binds the closing schedule; supplemental export binds pending evidence and ordered supplemental notifications, including a version-2 empty prefix. All kinds verify the selected receipt, explicit scope and canonical capture before creating a new output; there is no format fallback. The shared bounded regular-file reader rejects unsafe leaves.

This is offline evidence retention, not replay validation of strategy-generated pending state, external callback completeness, settlement, authenticated timing or recovery authority. Output remains exclusive and synced; an I/O failure is not acknowledgment. Existing files are never overwritten.
