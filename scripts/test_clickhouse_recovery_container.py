"""Local Docker context selection must never escape to a remote daemon."""
import json
import os
import socket
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import call, patch

import clickhouse_recovery_container as container


class DockerTargetTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.socket_path = self.root / "docker.sock"
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        listener.bind(str(self.socket_path))
        listener.close()
        self.endpoint = "unix://" + str(self.socket_path)
        self.context = [{
            "Name": "local-colima",
            "Endpoints": {"docker": {"Host": self.endpoint}},
        }]
        self.env = {
            "PATH": "/opt/homebrew/bin:/usr/bin:/bin",
            "HOME": str(self.root),
            "DOCKER_CONFIG": str(self.root / ".docker"),
            "DOCKER_CONTEXT": "local-colima",
            "DOCKER_HOST": "tcp://untrusted.example:2376",
            "DOCKER_TLS_VERIFY": "1",
            "DOCKER_CERT_PATH": str(self.root / "certs"),
        }

    def responses(self, context="local-colima", contexts=None, inspect_code=0,
                  show_code=0, endpoint=None):
        selected = subprocess.CompletedProcess(
            ["docker", "context", "show"], show_code,
            context.encode(), b"private diagnostic",
        )
        payload = self.context if contexts is None else contexts
        if endpoint is not None:
            payload = [{"Name": context, "Endpoints": {"docker": {"Host": endpoint}}}]
        inspected = subprocess.CompletedProcess(
            ["docker", "context", "inspect"], inspect_code,
            json.dumps(payload).encode(), b"private inspect diagnostic",
        )
        return [selected, inspected]

    def test_selects_socket_from_active_colima_context(self):
        with patch.dict(os.environ, self.env, clear=True), \
             patch.object(container.shutil, "which", return_value="/opt/homebrew/bin/docker"), \
             patch.object(container, "capture", side_effect=self.responses()) as run:
            executable, endpoint, env = container.docker_target()
        self.assertEqual(executable, "/opt/homebrew/bin/docker")
        self.assertEqual(endpoint, self.endpoint)
        self.assertEqual(env["PATH"], self.env["PATH"])
        self.assertEqual(env["HOME"], self.env["HOME"])
        self.assertEqual(env["DOCKER_CONFIG"], self.env["DOCKER_CONFIG"])
        self.assertEqual(env["DOCKER_CONTEXT"], "local-colima")
        self.assertNotIn("DOCKER_HOST", env)
        self.assertNotIn("DOCKER_TLS_VERIFY", env)
        self.assertNotIn("DOCKER_CERT_PATH", env)
        self.assertEqual(run.call_count, 2)
        self.assertEqual(run.call_args_list[0].args[0],
                         ("/opt/homebrew/bin/docker", "context", "show"))
        self.assertEqual(run.call_args_list[1].args[0],
                         ("/opt/homebrew/bin/docker", "context", "inspect", "local-colima"))

    def test_refuses_remote_tcp_and_ssh_endpoints(self):
        for endpoint in ("tcp://127.0.0.1:2375", "ssh://user@localhost", "http://localhost"):
            with self.subTest(endpoint=endpoint), \
                 patch.dict(os.environ, self.env, clear=True), \
                 patch.object(container.shutil, "which", return_value="/usr/bin/docker"), \
                 patch.object(container, "capture", side_effect=self.responses(endpoint=endpoint)):
                with self.assertRaisesRegex(RuntimeError, "local socket"):
                    container.docker_target()

    def test_refuses_missing_or_regular_file_socket(self):
        regular = self.root / "not-a-socket"
        regular.write_text("not a socket")
        for endpoint in ("unix:///definitely/missing/docker.sock", "unix://" + str(regular)):
            with self.subTest(endpoint=endpoint), \
                 patch.dict(os.environ, self.env, clear=True), \
                 patch.object(container.shutil, "which", return_value="/usr/bin/docker"), \
                 patch.object(container, "capture", side_effect=self.responses(endpoint=endpoint)):
                with self.assertRaisesRegex(RuntimeError, "local socket"):
                    container.docker_target()

    def test_refuses_ambiguous_context_inventory_and_identity_mismatch(self):
        cases = (
            [self.context[0], self.context[0]],
            [{"Name": "another", "Endpoints": {"docker": {"Host": self.endpoint}}}],
            [{"Name": "local-colima", "Endpoints": {}}],
            {},
        )
        for payload in cases:
            with self.subTest(payload=payload), \
                 patch.dict(os.environ, self.env, clear=True), \
                 patch.object(container.shutil, "which", return_value="/usr/bin/docker"), \
                 patch.object(container, "capture", side_effect=self.responses(contexts=payload)):
                with self.assertRaisesRegex(RuntimeError, "local socket"):
                    container.docker_target()

    def test_refuses_invalid_context_name_and_failed_inspection(self):
        for context, show_code, inspect_code in (("bad context", 0, 0),
                                                  ("local-colima", 1, 0),
                                                  ("local-colima", 0, 1)):
            with self.subTest(context=context, show_code=show_code, inspect_code=inspect_code), \
                 patch.dict(os.environ, self.env, clear=True), \
                 patch.object(container.shutil, "which", return_value="/usr/bin/docker"), \
                 patch.object(container, "capture", side_effect=self.responses(
                     context=context, show_code=show_code, inspect_code=inspect_code)):
                with self.assertRaises(RuntimeError):
                    container.docker_target()

    def test_refuses_symlink_socket_path(self):
        alias = self.root / "docker-alias.sock"
        alias.symlink_to(self.socket_path)
        with patch.dict(os.environ, self.env, clear=True), \
             patch.object(container.shutil, "which", return_value="/usr/bin/docker"), \
             patch.object(container, "capture", side_effect=self.responses(endpoint="unix://" + str(alias))):
            with self.assertRaisesRegex(RuntimeError, "local socket"):
                container.docker_target()

    def test_refuses_non_object_context_and_malformed_json(self):
        cases = (b"[17]", b"not-json", b"null", b"[]")
        for payload in cases:
            with self.subTest(payload=payload), \
                 patch.dict(os.environ, self.env, clear=True), \
                 patch.object(container.shutil, "which", return_value="/usr/bin/docker"), \
                 patch.object(container, "capture", side_effect=[
                     subprocess.CompletedProcess([], 0, b"local-colima", b""),
                     subprocess.CompletedProcess([], 0, payload, b""),
                 ]):
                with self.assertRaisesRegex(RuntimeError, "local socket"):
                    container.docker_target()

    def test_refuses_non_ascii_context_name_without_echoing_input(self):
        with patch.dict(os.environ, self.env, clear=True), \
             patch.object(container.shutil, "which", return_value="/usr/bin/docker"), \
             patch.object(container, "capture", return_value=subprocess.CompletedProcess(
                 [], 0, b"local-\xff", b"")):
            with self.assertRaisesRegex(RuntimeError, "invalid selected Docker context") as raised:
                container.docker_target()
        self.assertNotIn("local-", str(raised.exception))

    def test_docker_check_false_returns_failure_without_raising(self):
        failure = subprocess.CompletedProcess(["docker", "image", "inspect"], 1, b"", b"not cached")
        target = ("/usr/bin/docker", self.endpoint, {"PATH": "/usr/bin"})
        with patch.object(container, "docker_target", return_value=target), \
             patch.object(container, "capture", return_value=failure) as run:
            result = container.docker("image", "inspect", timeout=9, check=False)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stderr, b"not cached")
        self.assertEqual(run.call_args.kwargs["timeout"], 9)

    def test_docker_environment_uses_safe_defaults_and_drops_remote_overrides(self):
        with patch.dict(os.environ, {"PATH": "/custom/bin", "HOME": str(self.root),
                                     "DOCKER_HOST": "tcp://remote:2376", "DOCKER_TLS_VERIFY": "1",
                                     "DOCKER_CERT_PATH": "/private/certs"}, clear=True):
            env = container._docker_environment()
        self.assertEqual(env, {"PATH": "/custom/bin", "HOME": str(self.root),
                               "LC_ALL": "C", "TZ": "UTC"})

    def test_refuses_missing_docker_cli(self):
        with patch.dict(os.environ, self.env, clear=True), \
             patch.object(container.shutil, "which", return_value=None), \
             patch.object(container, "capture") as run:
            with self.assertRaisesRegex(RuntimeError, "CLI is unavailable"):
                container.docker_target()
        run.assert_not_called()

    def test_docker_pins_every_operation_to_resolved_local_socket(self):
        completed = subprocess.CompletedProcess(["docker", "info"], 0, b"ok", b"")
        target = ("/opt/homebrew/bin/docker", self.endpoint, {"PATH": "/opt/homebrew/bin"})
        with patch.object(container, "docker_target", return_value=target), \
             patch.object(container, "capture", return_value=completed) as run:
            result = container.docker("info", "--format", "<no value>", timeout=17)
        self.assertEqual(result.stdout, b"ok")
        run.assert_called_once_with(
            ("/opt/homebrew/bin/docker", "--host", self.endpoint,
             "info", "--format", "<no value>"),
            timeout=17, env={"PATH": "/opt/homebrew/bin"},
        )

    def test_server_creation_pins_network_and_resource_isolation(self):
        identifier = "a" * 64
        config = self.root / "recovery.xml"
        config.write_text("<clickhouse />")
        server = container.Server("sha256:" + "b" * 64, config)
        info = [{
            "HostConfig": {"NetworkMode": "none", "Privileged": False, "PortBindings": None},
            "Image": server.image,
            "Config": {"Labels": {"apexes.qualification": server.name}},
        }]
        results = [
            subprocess.CompletedProcess([], 0, identifier.encode(), b""),
            subprocess.CompletedProcess([], 0, json.dumps(info).encode(), b""),
            subprocess.CompletedProcess([], 0, b"", b""),
            subprocess.CompletedProcess([], 0, b"", b""),
            subprocess.CompletedProcess([], 0, b"", b""),
            subprocess.CompletedProcess([], 0, b"", b""),
        ]
        with patch.object(container, "docker", side_effect=results) as run, \
             patch.object(server, "sql", return_value=b"1"):
            self.assertIs(server.__enter__(), server)
            self.assertEqual(server.id, identifier)
            server.close()
        create = run.call_args_list[0].args
        self.assertEqual(create[0], "create")
        self.assertIn(("--network", "none"), [tuple(create[i:i + 2]) for i in range(len(create) - 1)])
        self.assertIn(("--memory", "3g"), [tuple(create[i:i + 2]) for i in range(len(create) - 1)])
        self.assertIn(("--cpus", "2"), [tuple(create[i:i + 2]) for i in range(len(create) - 1)])
        self.assertIn(("--pids-limit", "512"), [tuple(create[i:i + 2]) for i in range(len(create) - 1)])
        self.assertIn("--pull", create)
        self.assertIn("never", create)
        self.assertNotIn("-p", create)
        self.assertIsNone(server.id)

    def test_server_rejects_unexpected_isolation_and_removes_created_container(self):
        identifier = "c" * 64
        config = self.root / "recovery.xml"
        config.write_text("<clickhouse />")
        base = {
            "HostConfig": {"NetworkMode": "none", "Privileged": False, "PortBindings": None},
            "Image": "sha256:" + "d" * 64,
            "Config": {"Labels": {}},
        }
        mutations = (
            lambda info: info["HostConfig"].update(NetworkMode="bridge"),
            lambda info: info["HostConfig"].update(Privileged=True),
            lambda info: info["HostConfig"].update(PortBindings={"9000/tcp": []}),
            lambda info: info.update(Image="sha256:" + "e" * 64),
            lambda info: info["Config"]["Labels"].update({"apexes.qualification": "wrong"}),
        )
        for mutate in mutations:
            with self.subTest(mutation=mutate):
                server = container.Server("sha256:" + "d" * 64, config)
                info = json.loads(json.dumps(base))
                info["Config"]["Labels"]["apexes.qualification"] = server.name
                mutate(info)
                results = [
                    subprocess.CompletedProcess([], 0, identifier.encode(), b""),
                    subprocess.CompletedProcess([], 0, json.dumps([info]).encode(), b""),
                    subprocess.CompletedProcess([], 0, b"", b""),
                ]
                with patch.object(container, "docker", side_effect=results) as run:
                    with self.assertRaisesRegex(RuntimeError, "unexpected qualification container isolation"):
                        server.__enter__()
                self.assertIsNone(server.id)
                self.assertEqual(run.call_args_list[-1].args, ("rm", "-f", "-v", identifier))

    def test_server_removes_container_when_start_fails(self):
        identifier = "f" * 64
        config = self.root / "recovery.xml"
        config.write_text("<clickhouse />")
        server = container.Server("sha256:" + "1" * 64, config)
        info = [{
            "HostConfig": {"NetworkMode": "none", "Privileged": False, "PortBindings": None},
            "Image": server.image,
            "Config": {"Labels": {"apexes.qualification": server.name}},
        }]
        results = [
            subprocess.CompletedProcess([], 0, identifier.encode(), b""),
            subprocess.CompletedProcess([], 0, json.dumps(info).encode(), b""),
            RuntimeError("start failed"),
            subprocess.CompletedProcess([], 0, b"", b""),
        ]
        with patch.object(container, "docker", side_effect=results) as run:
            with self.assertRaisesRegex(RuntimeError, "start failed"):
                server.__enter__()
        self.assertEqual(run.call_args_list[-1].args, ("rm", "-f", "-v", identifier))
        self.assertIsNone(server.id)

    def test_failed_docker_command_keeps_only_redacted_bounded_diagnostic(self):
        failure = subprocess.CompletedProcess(
            ["docker", "exec"], 1, b"", b"missing /Users/private/worktree/data\nsecret detail",
        )
        with patch.object(container, "docker_target", return_value=("/usr/bin/docker", self.endpoint, {})), \
             patch.object(container, "capture", return_value=failure):
            with self.assertRaisesRegex(RuntimeError, r"missing \u003cpath\u003e") as raised:
                container.docker("exec", "container-id")
        self.assertNotIn("/Users/private", str(raised.exception))
        self.assertNotIn("secret detail", str(raised.exception))


class ContainerOperationTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.config = self.root / "recovery.xml"
        self.config.write_text("<clickhouse />")
        self.server = container.Server("sha256:" + "a" * 64, self.config)
        self.server.id = "b" * 64

    def completed(self, args, code=0, stdout=b"", stderr=b""):
        return subprocess.CompletedProcess(args, code, stdout, stderr)

    def test_sql_is_bounded_and_selects_the_requested_database(self):
        result = self.completed([], stdout=b"1\n")
        with patch.object(container, "docker", return_value=result) as run:
            self.assertEqual(self.server.sql("SELECT 1", database="synthetic", timeout=19), b"1\n")
        args = run.call_args.args
        self.assertEqual(args[:5], ("exec", self.server.id, "clickhouse-client", "--host", "127.0.0.1"))
        self.assertIn(("--database", "synthetic"), [tuple(args[i:i + 2]) for i in range(len(args) - 1)])
        self.assertIn(("--max_threads", "2"), [tuple(args[i:i + 2]) for i in range(len(args) - 1)])
        self.assertIn(("--max_result_rows", "100"), [tuple(args[i:i + 2]) for i in range(len(args) - 1)])
        self.assertIn(("--max_result_bytes", "1048576"), [tuple(args[i:i + 2]) for i in range(len(args) - 1)])
        self.assertEqual(run.call_args.kwargs["timeout"], 19)

    def test_archive_digest_requires_bounded_nonempty_archive_and_sha256(self):
        digest = "c" * 64
        with patch.object(container, "docker", side_effect=[
            self.completed([], stdout=b"19"), self.completed([], stdout=(digest + "  " + container.ARCHIVE + "\n").encode()),
        ]) as run:
            self.assertEqual(self.server.archive_digest(), (19, digest))
        self.assertEqual(run.call_count, 2)
        invalid_sizes = (b"0", str(container.MAX_ARCHIVE + 1).encode(), b"-1", b"not-a-size")
        for size in invalid_sizes:
            with self.subTest(size=size), patch.object(container, "docker", return_value=self.completed([], stdout=size)):
                with self.assertRaises(RuntimeError):
                    self.server.archive_digest()
        for raw_digest in ("short", "g" * 64, "c" * 65, "c" * 64 + "extra",
                           "c" * 64 + "  /tmp/other.zip", "c" * 64 + "  " + container.ARCHIVE + " extra"):
            with self.subTest(digest=raw_digest), patch.object(container, "docker", side_effect=[
                self.completed([], stdout=b"19"),
                self.completed([], stdout=(raw_digest + "\n").encode()),
            ]):
                with self.assertRaises(RuntimeError):
                    self.server.archive_digest()

    def test_export_checks_archive_before_copy_and_returns_pinned_digest(self):
        digest = "d" * 64
        target = self.root / "archive.zip"
        with patch.object(container, "docker", side_effect=[
            self.completed([], stdout=b"23"),
            self.completed([], stdout=(digest + "  " + container.ARCHIVE + "\n").encode()),
            self.completed([], stdout=b""),
        ]) as run:
            self.assertEqual(self.server.export_archive(target), (23, digest))
        self.assertEqual(run.call_args_list[-1].args[0], "cp")
        self.assertIn(f"{self.server.id}:{container.ARCHIVE}", run.call_args_list[-1].args)
        self.assertEqual(run.call_args_list[-1].args[-1], str(target))

    def test_import_copies_then_fixes_mode_then_rehashes(self):
        digest = "e" * 64
        source = self.root / "archive.zip"
        source.write_bytes(b"synthetic")
        with patch.object(container, "docker", side_effect=[
            self.completed([], stdout=b""), self.completed([], stdout=b""),
            self.completed([], stdout=b"9"),
            self.completed([], stdout=(digest + "  " + container.ARCHIVE + "\n").encode()),
        ]) as run:
            self.assertEqual(self.server.import_archive(source), (9, digest))
        self.assertEqual(run.call_args_list[0].args[0], "cp")
        self.assertEqual(run.call_args_list[1].args, ("exec", "--user", "0", self.server.id,
                                                      "chmod", "0644", container.ARCHIVE))
        self.assertEqual(run.call_args_list[2].args[0:4],
                         ("exec", self.server.id, "stat", "-c"))

    def test_image_id_accepts_only_exact_local_content_address(self):
        digest = "f" * 64
        with patch.object(container, "docker", return_value=self.completed([], stdout=("sha256:" + digest + "\n").encode())):
            self.assertEqual(container.image_id(), "sha256:" + digest)
        for value in (b"", b"latest", b"sha256:abc", b"sha256:" + b"z" * 64):
            with self.subTest(value=value), patch.object(container, "docker", return_value=self.completed([], stdout=value)):
                with self.assertRaises(RuntimeError):
                    container.image_id()

    def test_close_removes_only_the_owned_container_and_is_idempotent(self):
        with patch.object(container, "docker", return_value=self.completed([])) as run:
            self.server.close()
            self.server.close()
        run.assert_called_once_with("rm", "-f", "-v", "b" * 64)
        self.assertIsNone(self.server.id)


if __name__ == "__main__":
    unittest.main()
