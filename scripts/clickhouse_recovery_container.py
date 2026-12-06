"""Disposable local-Docker ClickHouse server; no host database connections."""
import json
import os
import re
import secrets
import time

from clickhouse_recovery_process import capture

DOCKER = ("docker", "--host", "unix:///var/run/docker.sock")
IMAGE = "clickhouse/clickhouse-server:25.12"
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


def docker(*args, timeout=60, check=True):
    result = capture((*DOCKER, *args), timeout=timeout,
                     env={"PATH": os.defpath, "LC_ALL": "C", "TZ": "UTC"})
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
        length = int(docker("exec", self.id, "stat", "-c", "%s", ARCHIVE).stdout)
        if not 0 < length <= MAX_ARCHIVE:
            raise RuntimeError("unexpected native archive size")
        digest = docker("exec", self.id, "sha256sum", ARCHIVE).stdout.decode().split()[0]
        if not re.fullmatch(r"[a-f0-9]{64}", digest):
            raise RuntimeError("unexpected archive digest")
        return length, digest

    def export_archive(self, path):
        expected = self.archive_digest()
        docker("cp", f"{self.id}:{ARCHIVE}", str(path))
        return expected

    def import_archive(self, path):
        docker("cp", str(path), f"{self.id}:{ARCHIVE}")
        docker("exec", "--user", "0", self.id, "chmod", "0644", ARCHIVE)
        return self.archive_digest()
