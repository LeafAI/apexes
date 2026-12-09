"""Bound a selected native verifier's output while it runs, not after exit.

This is a local execution boundary for independently selected executables,
not a sandbox for hostile binaries. No inherited credentials, stdin, stderr
or mutable candidate paths are required by the review protocols.
"""
import os
import selectors
import signal
import subprocess
import time


def run(command, root, maximum, timeout):
    if type(maximum) is not int or maximum <= 0 or timeout <= 0:
        raise ValueError("invalid native receipt capacity or deadline")
    deadline = time.monotonic() + timeout
    with subprocess.Popen(
        command, cwd=root, env={"PATH": os.defpath, "LC_ALL": "C"},
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL, start_new_session=True,
    ) as child:
        try:
            result = bytearray()
            # A pipe prevents unbounded disk writes. Use an absolute deadline
            # even if the child continuously emits small chunks.
            with selectors.DefaultSelector() as selector:
                selector.register(child.stdout, selectors.EVENT_READ)
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0 or not selector.select(remaining):
                        raise subprocess.TimeoutExpired(command, timeout)
                    chunk = os.read(child.stdout.fileno(),
                                    min(65536, maximum + 1 - len(result)))
                    if not chunk:
                        break
                    result.extend(chunk)
                    if len(result) > maximum:
                        raise ValueError("native receipt exceeds capacity")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise subprocess.TimeoutExpired(command, timeout)
            if child.wait(timeout=remaining) != 0:
                raise ValueError("native verifier refused")
            if not result:
                raise ValueError("native verifier returned no receipt")
            return bytes(result)
        except BaseException:
            # A descendant may retain stdout after its parent exits. Stop
            # the whole newly created group on refusal, then reap our child.
            # This cannot signal the invoking process's own group.
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            child.wait()
            raise
