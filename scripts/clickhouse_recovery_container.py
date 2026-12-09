"""Disposable local-Docker ClickHouse server; no host database connections."""
import json
import os
import re
import secrets
import shutil
import stat
import time

from clickhouse_recovery_process import capture

IMAGE = "clickhouse/clickhouse-server:25.12"
_CONTEXT_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}\Z")
BACKUP_DIR = "/var/lib/clickhouse/backups"
ARCHIVE = BACKUP_DIR + "/synthetic.zip"
MAX_ARCHIVE = 64 * 1024 * 1024
CONFIG = """<clickhouse>
    <backups><allowed_path>/var/lib/clickhouse/backups/</allowed_path></backups>
    <background_schedule_pool_size>16</background_schedule_pool_size>
    <background_buffer_flush_schedule_pool_size>8</background_buffer_flush_schedule_pool_size>
    <background_message_broker_schedule_pool_size>8</background_message_broker_schedule_pool_size>
    <background_distributed_schedule_pool_size>8</background_distributed_schedule_pool_size>
    <max_thread_pool_size>256</max_thread_pool_size>
</clickhouse>
"""


def _docker_environment():
    # Preserve only the local CLI discovery/configuration inputs. In
    # particular, DOCKER_HOST and TLS variables are deliberately omitted:
    # the selected context is inspected and pinned to a local Unix socket.
    env = {
        "PATH": os.environ.get("PATH", os.defpath),
        "HOME": os.path.expanduser("~"),
        "LC_ALL": "C",
        "TZ": "UTC",
    }
    for key in ("DOCKER_CONFIG", "DOCKER_CONTEXT"):
        if key in os.environ:
            env[key] = os.environ[key]
    return env


def docker_target():
    """Resolve the selected Docker context to a verified local Unix socket."""
    executable = shutil.which("docker", path=os.environ.get("PATH", os.defpath))
    if not executable or not os.path.isabs(executable):
        raise RuntimeError("local Docker CLI is unavailable")
    env = _docker_environment()
    selected = capture((executable, "context", "show"), env=env, timeout=10,
                       stdout_limit=4096, stderr_limit=4096)
    if selected.returncode:
        raise RuntimeError("cannot identify selected Docker context")
    try:
        context = selected.stdout.decode("ascii", "strict").strip()
    except UnicodeError as error:
        raise RuntimeError("invalid selected Docker context") from error
    if not _CONTEXT_NAME.fullmatch(context):
        raise RuntimeError("invalid selected Docker context")
    inspected = capture((executable, "context", "inspect", context), env=env,
                        timeout=10, stdout_limit=64 * 1024, stderr_limit=4096)
    if inspected.returncode:
        raise RuntimeError("cannot inspect selected Docker context")
    try:
        contexts = json.loads(inspected.stdout)
        if not isinstance(contexts, list) or len(contexts) != 1:
            raise ValueError("unexpected context inventory")
        selected_context = contexts[0]
        if not isinstance(selected_context, dict):
            raise ValueError("invalid selected context object")
        if selected_context.get("Name") != context:
            raise ValueError("selected context identity mismatch")
        endpoint = selected_context["Endpoints"]["docker"]["Host"]
        if not isinstance(endpoint, str) or not endpoint.startswith("unix://"):
            raise ValueError("Docker endpoint is not a local Unix socket")
        socket_path = endpoint[len("unix://"):]
        if not os.path.isabs(socket_path) or "\x00" in socket_path:
            raise ValueError("Docker socket path is invalid")
        # lstat deliberately rejects a socket-path symlink. The selected
        # endpoint must itself be the socket whose identity we just checked.
        if not stat.S_ISSOCK(os.lstat(socket_path).st_mode):
            raise ValueError("selected Docker endpoint is not a direct socket")
    except (KeyError, TypeError, ValueError, OSError, UnicodeError) as error:
        raise RuntimeError("selected Docker context is not a usable local socket") from error
    return executable, endpoint, env


def docker(*args, timeout=60, check=True):
    executable, endpoint, env = docker_target()
    result = capture((executable, "--host", endpoint, *args), timeout=timeout, env=env)
    if check and result.returncode:
        # Retain a bounded, path-redacted diagnostic so CI can distinguish
        # ClickHouse fixture/schema failures from Docker transport failures.
        detail = result.stderr.decode("utf-8", "replace").strip().splitlines()
        summary = re.sub(r"/[^\s]+", "<path>", detail[0])[:240] if detail else "no stderr"
        raise RuntimeError(f"isolated Docker {args[0]} failed: {summary}")
    return result


def image_id():
    value = docker("image", "inspect", "--format", "{{.Id}}", IMAGE).stdout.decode().strip()
    if not re.fullmatch(r"sha256:[a-f0-9]{64}", value):
        raise RuntimeError("unexpected local ClickHouse image ID")
    return value


class Server:
    def __init__(self, image, config):
        self.name = "apexes-clickhouse-qual-" + secrets.token_hex(12)
        self.image = image
        self.config = config
        self.id = None

    def __enter__(self):
        try:
            value = docker(
                "create", "--pull", "never", "--network", "none",
                "--name", self.name, "--label", "apexes.qualification=" + self.name,
                "--memory", "3g", "--cpus", "2", "--pids-limit", "512",
                "--ulimit", "nofile=262144:262144",
                "--env", "CLICKHOUSE_SKIP_USER_SETUP=1",
                "--mount", f"type=bind,src={self.config},dst=/etc/clickhouse-server/config.d/apexes-recovery.xml,readonly",
                self.image,
            ).stdout.decode().strip()
            if not re.fullmatch(r"[a-f0-9]{64}", value):
                raise RuntimeError("invalid disposable container ID")
            self.id = value
            info = json.loads(docker("inspect", self.id).stdout)[0]
            if (info["HostConfig"]["NetworkMode"] != "none"
                    or info["HostConfig"]["Privileged"]
                    or info["HostConfig"]["PortBindings"]
                    or info["Image"] != self.image
                    or info["Config"]["Labels"].get("apexes.qualification") != self.name):
                raise RuntimeError("unexpected qualification container isolation")
            docker("start", self.id)
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                try:
                    if self.sql("SELECT 1", timeout=5).strip() == b"1":
                        break
                except RuntimeError:
                    pass
                time.sleep(0.5)
            else:
                raise RuntimeError("isolated ClickHouse startup timed out")
            docker("exec", "--user", "0", self.id, "mkdir", "-p", BACKUP_DIR)
            docker("exec", "--user", "0", self.id, "chown", "clickhouse:clickhouse", BACKUP_DIR)
            return self
        except BaseException:
            self.close()
            raise

    def close(self):
        if self.id is not None:
            docker("rm", "-f", "-v", self.id)
            self.id = None

    def __exit__(self, *_):
        self.close()

    def sql(self, query, database="default", timeout=60):
        return docker(
            "exec", self.id, "clickhouse-client", "--host", "127.0.0.1",
            "--database", database, "--query", query,
            "--max_threads", "2", "--max_result_rows", "100",
            "--max_result_bytes", "1048576", timeout=timeout,
        ).stdout

    def archive_digest(self):
        raw_length = docker("exec", self.id, "stat", "-c", "%s", ARCHIVE).stdout
        if not re.fullmatch(rb"[0-9]{1,8}\n?", raw_length):
            raise RuntimeError("unexpected native archive size")
        length = int(raw_length)
        if not 0 < length <= MAX_ARCHIVE:
            raise RuntimeError("unexpected native archive size")
        raw_digest = docker("exec", self.id, "sha256sum", ARCHIVE).stdout
        try:
            fields = raw_digest.decode("ascii", "strict").split()
        except UnicodeError as error:
            raise RuntimeError("unexpected archive digest") from error
        if (len(fields) != 2 or fields[1] != ARCHIVE
                or not re.fullmatch(r"[a-f0-9]{64}", fields[0])):
            raise RuntimeError("unexpected archive digest")
        return length, fields[0]

    def export_archive(self, path):
        expected = self.archive_digest()
        docker("cp", f"{self.id}:{ARCHIVE}", str(path))
        return expected

    def import_archive(self, path):
        docker("cp", str(path), f"{self.id}:{ARCHIVE}")
        docker("exec", "--user", "0", self.id, "chmod", "0644", ARCHIVE)
        return self.archive_digest()
