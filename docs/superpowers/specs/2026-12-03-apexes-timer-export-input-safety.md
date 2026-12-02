# F04.02 — Offline timer export input safety

The timing export CLI and offline historical evidence reader use a common descriptor-bound bounded regular-file reader. The final path component is opened read-only with no-follow, nonblocking and close-on-exec flags. Directory, FIFO, socket, symlink and oversized inputs are refused; descriptor metadata and the bounded read refer to the same opened file. Existing independent receipt and canonical capture checks remain mandatory. Invalid inputs do not initiate output creation. Existing output create-new behavior is unchanged.

Parent directories must be trusted. This is not a filesystem sandbox, protection against concurrent regular-file writes, or proof of upstream observation completeness. The CLI is offline and grants no execution, recovery or live timing authority. Tests exercise descriptor replacement and input refusal, plus original verified export and no-overwrite semantics.
