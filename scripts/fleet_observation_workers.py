"""Private worker protocol for hard-deadline fleet observation sweeps.

Socket timeouts alone do not bound DNS lookup or a trickling HTTP header.
A parent releases network activity only after every worker has admitted
its selected credential. No credential appears in argv or child env.
"""
import os
from pathlib import Path
import selectors
import subprocess
import sys
import time

# Isolated interpreter mode does not add the script directory to sys.path.
if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parent))

import canary_audit as audit
import collect_fleet_observations as fleet

MAX_FRAME = 65536
PREFLIGHT_SECONDS = 5.0
SWEEP_SECONDS = 3.0
READ_SIZE = 8192
READY = {"ready": True}
GO = b"go\n"
require = audit.require


def frame(value):
    data = audit.canonical(value)
    require(len(data) <= MAX_FRAME, "worker frame too large")
    return data


def parse_frame(data):
    require(data.endswith(b"\n") and data.count(b"\n") == 1,
            "invalid worker framing")
    value = audit.parse(data, MAX_FRAME)
    require(frame(value) == data, "noncanonical worker frame")
    return value


def child_environment():
    # Do not give one worker the other workers' tokens or inherited
    # Python injection / TLS key logging settings. Retain system trust
    # overrides that the existing default TLS context already honors.
    return {name: os.environ[name] for name in (
        "SSL_CERT_FILE", "SSL_CERT_DIR", "LANG", "LC_ALL", "TZ"
    ) if name in os.environ}


class Worker:
    def __init__(self, path):
        self.process = subprocess.Popen(
            [sys.executable, "-I", "-B", str(path)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, close_fds=True, env=child_environment(),
        )
        try:
            os.set_blocking(self.process.stdin.fileno(), False)
            os.set_blocking(self.process.stdout.fileno(), False)
        except BaseException:
            self.process.kill()
            self.process.wait()
            self.process.stdin.close()
            self.process.stdout.close()
            raise

    def close(self):
        self.process.stdin.close()
        self.process.stdout.close()


def exchange(workers, payloads, deadline, *, terminal):
    """Concurrent bounded pipe exchange, one frame per worker per phase.

    The ready phase expects one complete line and leaves the child waiting
    on stdin. The terminal phase sends GO and accepts a complete
    line only on EOF. Invalid or incomplete frames are isolated.
    """
    results = [None] * len(workers)
    pending = set(range(len(workers)))
    incoming = [bytearray() for _ in workers]
    outgoing = [memoryview(payload) for payload in payloads]
    with selectors.DefaultSelector() as selector:
        def unregister(file):
            try:
                selector.unregister(file)
            except KeyError:
                pass

        def finish(index, valid):
            worker = workers[index]
            unregister(worker.process.stdin)
            unregister(worker.process.stdout)
            pending.discard(index)
            if valid and not outgoing[index]:
                try:
                    results[index] = parse_frame(bytes(incoming[index]))
                except (ValueError, TypeError, OverflowError, RecursionError):
                    pass

        for index, worker in enumerate(workers):
            selector.register(worker.process.stdin, selectors.EVENT_WRITE, (index, True))
            selector.register(worker.process.stdout, selectors.EVENT_READ, (index, False))
        while pending:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            for key, _ in selector.select(remaining):
                if time.monotonic() >= deadline:
                    break
                index, writing = key.data
                if index not in pending:
                    continue
                try:
                    if writing:
                        n = os.write(key.fd, outgoing[index])
                        outgoing[index] = outgoing[index][n:]
                        if not outgoing[index]:
                            unregister(key.fileobj)
                            # Leave the pipe open until cleanup; the worker
                            # consumes exactly one GO and does not await EOF.
                    else:
                        chunk = os.read(key.fd, READ_SIZE)
                        if not chunk:
                            finish(index, terminal)
                            continue
                        incoming[index].extend(chunk)
                        if len(incoming[index]) > MAX_FRAME or incoming[index].count(b"\n") > 1:
                            finish(index, False)
                        elif b"\n" in incoming[index]:
                            if not incoming[index].endswith(b"\n"):
                                finish(index, False)
                            elif not terminal:
                                finish(index, True)
                except BlockingIOError:
                    continue
                except OSError:
                    finish(index, False)
    return results


def cleanup(workers):
    # Signal every incomplete worker before reaping any of them.
    for worker in workers:
        try:
            if worker.process.poll() is None:
                worker.process.kill()
        except ProcessLookupError:
            pass
    for worker in workers:
        try:
            worker.close()
        finally:
            worker.process.wait()


def collect(selected, tokens, *, worker_path=None):
    """Return per-selection observations or refuse the entire preflight.

    The network deadline is shared, not multiplied by the number of
    selected endpoints. A stalled worker cannot postpone healthy peers.
    """
    path = worker_path or Path(__file__).resolve()
    workers = []
    require(len(selected) == len(tokens) and 1 <= len(selected) <= fleet.MAX_SESSIONS,
            "invalid worker selection")
    payloads = [frame({"selected": row, "token": token})
                for row, token in zip(selected, tokens, strict=True)]
    preflight_deadline = time.monotonic() + PREFLIGHT_SECONDS
    try:
        for _ in selected:
            require(time.monotonic() < preflight_deadline, "worker preflight timed out")
            workers.append(Worker(path))
        ready = exchange(workers, payloads, preflight_deadline, terminal=False)
        require(time.monotonic() < preflight_deadline
                and all(type(value) is dict and set(value) == {"ready"}
                    and value["ready"] is True for value in ready),
                "fleet worker credential preflight refused")
        deadline = time.monotonic() + SWEEP_SECONDS
        responses = exchange(workers, [GO] * len(workers), deadline, terminal=True)
        observations = []
        for selected_row, worker, response in zip(selected, workers, responses, strict=True):
            row = None
            # Require the terminal frame AND successful worker termination.
            # EOF can precede waitpid by a scheduling quantum.
            if response is not None:
                try:
                    code = worker.process.wait(timeout=max(0.0, deadline - time.monotonic()))
                    require(code == 0, "worker did not exit successfully")
                    fleet.fields(response, ("observation",))
                    if response["observation"] is not None:
                        row = fleet.validate_observation(response["observation"], selected_row,
                                                         time.time_ns())
                except (ValueError, TypeError, KeyError, OSError, OverflowError,
                        RecursionError, fleet.relay.Refused, subprocess.TimeoutExpired):
                    row = None
            observations.append(row)
        return observations
    finally:
        cleanup(workers)


def worker():
    """No network before GO; exact pinned TLS bytes stay in this worker."""
    try:
        payload = parse_frame(sys.stdin.buffer.readline(MAX_FRAME + 1))
        fleet.fields(payload, ("selected", "token"))
        row = payload["selected"]
        version = 2 if "tls" in row else 1
        selected = fleet.config(audit.canonical({"schema_version": version, "sessions": [row]}))[0]
        token = fleet.relay.token({selected["token_env"]: payload["token"]}, selected["token_env"])
        context = fleet.fleet_mtls.context(selected["tls"]) if selected.get("tls") is not None else None
        sys.stdout.buffer.write(frame(READY))
        sys.stdout.buffer.flush()
        if sys.stdin.buffer.readline(len(GO) + 1) != GO:
            return 1
        result = fleet.collect_one(selected, token, lambda r, t: fleet.fetch(r, t, context))
        sys.stdout.buffer.write(frame({"observation": result}))
        sys.stdout.buffer.flush()
        return 0
    except (ValueError, OSError, TypeError, KeyError, OverflowError, RecursionError, fleet.relay.Refused):
        return 1


if __name__ == "__main__":
    sys.exit(worker())
