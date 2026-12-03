"""Bounded binary stdout/stderr capture for trusted local Docker CLI calls."""
import os
import selectors
import subprocess
import time

from strategy_recovery_process import stop_group

MAX_STDOUT = 64 * 1024 * 1024
MAX_STDERR = 1024 * 1024
MAX_TIMEOUT = 60
CHUNK = 65536


def capture(args, *, env, timeout, stdout_limit=MAX_STDOUT, stderr_limit=MAX_STDERR):
    if not (0 < timeout <= MAX_TIMEOUT and 0 < stdout_limit <= MAX_STDOUT
            and 0 < stderr_limit <= MAX_STDERR):
        raise ValueError('invalid Docker command budget')
    deadline = time.monotonic() + timeout
    process = subprocess.Popen(args, env=env, stdin=subprocess.DEVNULL,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                               start_new_session=True)
    buffers = {process.stdout: (bytearray(), stdout_limit),
               process.stderr: (bytearray(), stderr_limit)}
    try:
        with selectors.DefaultSelector() as selector:
            for stream in buffers:
                selector.register(stream, selectors.EVENT_READ)
            while selector.get_map():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError('isolated Docker command deadline exceeded')
                for key, _ in selector.select(remaining):
                    if time.monotonic() >= deadline:
                        raise RuntimeError('isolated Docker command deadline exceeded')
                    data, limit = buffers[key.fileobj]
                    block = os.read(key.fd, min(CHUNK, limit - len(data) + 1))
                    if not block:
                        selector.unregister(key.fileobj)
                    elif len(block) + len(data) > limit:
                        raise RuntimeError('isolated Docker output exceeds capacity')
                    else:
                        data.extend(block)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RuntimeError('isolated Docker command deadline exceeded')
        try:
            code = process.wait(timeout=remaining)
        except subprocess.TimeoutExpired as error:
            raise RuntimeError('isolated Docker command deadline exceeded') from error
    except BaseException:
        stop_group(process)
        raise
    finally:
        process.stdout.close()
        process.stderr.close()
    return subprocess.CompletedProcess(args, code, bytes(buffers[process.stdout][0]),
                                       bytes(buffers[process.stderr][0]))
