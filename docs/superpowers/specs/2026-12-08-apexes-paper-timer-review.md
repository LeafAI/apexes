# Independent fresh-paper timer review (#252)

The offline apexes-paper-timer-review executable joins the selected
fresh-paper operator capture and optional read-only timer archive export.
It reuses the native canonical pending-timer decoder; matching file hashes
alone are not treated as valid timer evidence.

Build: cargo build --locked -p apexes-engine --bin apexes-paper-timer-review

Before review, independently retain the exact SHA-256 of the completed
manifest, configuration, trusted Drift source, receipt file and selected
scope file. Do not recalculate the selections from an untrusted bundle
at review time. Receipt-file SHA-256 and logical receipt SHA-256 are
different identities. Keep the independent selection outside the capture
directory.

    apexes-paper-timer-review --capture-dir /private/timer-run \
      --manifest-sha256 "$MANIFEST_PIN" --config-sha256 "$CONFIG_PIN" \
      --source-sha256 "$SOURCE_PIN" --scope-sha256 "$SCOPE_PIN" \
      --receipt-sha256 "$RECEIPT_FILE_PIN"

Only a completed version-one fresh-paper testnet manifest with the three
exact expected files and all authority flags false is accepted. The
manifest must match the independent input and file selections. The
reviewer reads bounded regular files without following their final
symlink, checks the exact file digests, validates the selected Binance
symbol scope and pending receipt, and re-verifies canonical encoding,
timer observations and pending state with the same native decoder used
by the timer archive operator. It does not execute the source, obtain
gateway credentials, contact an exchange or connect to storage.

Optional archive comparison: separately publish and export the selected
pending record using the explicit archive operator described in the
timer storage spec. Preserve the read-only export's JSON stdout report
and independently retain its exact file digest, alongside the selected
session identifier. Supply the preceding local review arguments plus:

    --exported-capture verified-pending.json \
    --archive-report archive-export-report.json \
    --archive-report-sha256 "$EXPORT_REPORT_PIN" --session reviewed-session-1

All four optional arguments are required together. The report must
identify that session, pending kind, logical receipt and exported
outcome, without trading or recovery authority. The exported bytes must
match the canonical original's exact digest; an inserted report,
different session, different kind or altered file is refused.

Success prints a JSON review with the selected digests, observation count
and whether archive bytes match. It is a local evidence review only:
the independently retained digests must be trustworthy. It neither
attests external custody nor proves the archive server identity, actual
upstream coverage, live execution, service qualification or managed
recovery. The configuration and source pins are compared with the
manifest, not re-executed or independently inspected. Parent directories
must remain trusted; this is not a filesystem sandbox.

Regression tests cover the canonical local and archived cases, missing
or tampered files, invalid independent selections, re-pinned noncanonical
evidence, re-pinned different scope, manifest authority escalation,
archive report substitution, incomplete archive inputs and final symlinks.

For optional independent original-input verification and explicit
market-free timer schedule replay, see
[quiet timer replay](2026-12-08-apexes-quiet-timer-replay.md).
The original structural review mode remains available.
