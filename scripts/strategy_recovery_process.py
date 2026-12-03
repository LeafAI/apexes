"""Bounded subprocess capture for isolated qualification cases."""
from dataclasses import dataclass
import os
import selectors
import signal
import subprocess
import time

MAX_OUTPUT = 8 * 1024 * 1024
CASE_TIMEOUT = 240
STOP_TIMEOUT = 5
CHUNK = 65536


@dataclass(frozen=True)
class CaseResult:
    returncode: int
    stdout: str


def stop_group(process):
    # The leader may have exited while a descendant still owns the pipe.
    # Signal the original session's group even in that case. The group is
    # private to this child; intentionally detached descendants are outside
    # this cleanup guarantee.
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    process.wait(timeout=STOP_TIMEOUT)


def run_case(args, *, cwd, env, timeout=CASE_TIMEOUT, limit=MAX_OUTPUT):
    if not 0 < timeout <= CASE_TIMEOUT or not 0 < limit <= MAX_OUTPUT:
        raise ValueError("invalid qualification process budget")
    deadline = time.monotonic() + timeout
    data = bytearray()
    process = subprocess.Popen(args, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                               start_new_session=True)
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(process.stdout, selectors.EVENT_READ)
            while selector.get_map():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError("qualification case deadline exceeded")
                for key, _ in selector.select(remaining):
                    # At most one sentinel byte beyond the budget is read.
                    block = os.read(key.fd, min(CHUNK, limit - len(data) + 1))
                    if not block:
                        selector.unregister(key.fileobj)
                        continue
                    if len(data) + len(block) > limit:
                        raise RuntimeError("qualification case output exceeds capacity")
                    data.extend(block)
        # Decode before reaping the leader, so any failure cleanup still
        # addresses the original child process group.
        output = data.decode("utf-8")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RuntimeError("qualification case deadline exceeded")
        try:
            returncode = process.wait(timeout=remaining)
        except subprocess.TimeoutExpired as error:
            raise RuntimeError("qualification case deadline exceeded") from error
        # Reject invalid UTF-8 rather than replacing bytes that might affect
        # the exact pass parser. Do not expose captured output on refusal.
        return CaseResult(returncode, output)
    except BaseException:
        stop_group(process)
        raise
    finally:
        process.stdout.close()
