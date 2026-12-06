"""Bounded, isolated subprocess I/O for the public-depth acquisition workflow.

Output is drained concurrently into private retained files. A failed command
cannot consume unbounded disk space through stdout/stderr, nor block the
collector waiting for an undrained pipe. On failure the child process group
is stopped, not retried. This does not sandbox the child or bound its direct
writes to the capture store.
"""
import os
from pathlib import Path
import selectors
import signal
import subprocess
import time

BLOCK = 64 * 1024
MAX_STDERR = 4 * 1024 * 1024
STOP_TIMEOUT = 5
POLL_INTERVAL = 0.25


class StageError(Exception):
    """A fixed diagnostic, never containing output, command or environment."""


def private_file(path):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                 0o600)
    return os.fdopen(fd, "wb")


def stop_group(process):
    # The leader may already have exited while descendants retain the pipes.
    # Always target the isolated group, including on timeout after leader exit.
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    try:
        process.wait(timeout=STOP_TIMEOUT)
    except subprocess.TimeoutExpired:
        raise StageError("process group cleanup timed out") from None


def validate_limits(timeout, stdout_limit, stderr_limit):
    for value in (timeout, stdout_limit, stderr_limit):
        if type(value) is not int or value <= 0:
            raise ValueError("invalid stage limit")


def drain(process, stdout, stderr, deadline, stdout_limit, stderr_limit):
    streams = {
        process.stdout: [stdout, stdout_limit, 0, "stdout"],
        process.stderr: [stderr, stderr_limit, 0, "stderr"],
    }
    with selectors.DefaultSelector() as selector:
        for pipe in streams:
            os.set_blocking(pipe.fileno(), False)
            selector.register(pipe, selectors.EVENT_READ)
        while selector.get_map():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise StageError("timed out")
            for key, _ in selector.select(min(remaining, POLL_INTERVAL)):
                pipe = key.fileobj
                target, limit, count, label = streams[pipe]
                # Read at most one byte beyond the remaining allowance. Keep
                # the exact bounded prefix even if the producer exceeds it.
                try:
                    raw = os.read(pipe.fileno(), min(BLOCK, limit - count + 1))
                except BlockingIOError:
                    continue
                if not raw:
                    selector.unregister(pipe)
                    continue
                allowed = min(len(raw), limit - count)
                if allowed:
                    target.write(raw[:allowed])
                    streams[pipe][2] += allowed
                if allowed != len(raw):
                    raise StageError(label + " exceeded retained byte limit")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise StageError("timed out")
        try:
            code = process.wait(timeout=remaining)
        except subprocess.TimeoutExpired:
            raise StageError("timed out") from None
    if code != 0:
        raise StageError(f"exited with status {code}")


def sync_output(*streams):
    for stream in streams:
        stream.flush()
        os.fsync(stream.fileno())


def run(command, output, timeout, env, *, stdout_limit, stderr_limit=MAX_STDERR):
    """Run exactly once; retain bounded diagnostics even if execution fails."""
    validate_limits(timeout, stdout_limit, stderr_limit)
    output = Path(output)
    with private_file(output) as stdout, private_file(output.with_suffix(".stderr")) as stderr:
        process = None
        completed = False
        try:
            deadline = time.monotonic() + timeout
            process = subprocess.Popen(command, stdin=subprocess.DEVNULL,
                                       stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                       env=env, start_new_session=True)
            try:
                drain(process, stdout, stderr, deadline, stdout_limit, stderr_limit)
                completed = True
            finally:
                try:
                    if not completed:
                        stop_group(process)
                finally:
                    process.stdout.close()
                    process.stderr.close()
        finally:
            sync_output(stdout, stderr)
