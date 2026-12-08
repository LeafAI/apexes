#!/usr/bin/env python3
"""Exercise the real native finite result through the selected candidate cohort."""
import json
from pathlib import Path
import secrets
import shutil
import socket
import tempfile
import time

import canary_cohort_executor as cohort
import canary_release as policy
import collect_bound_canary_health as bound
import collect_bound_native_shadow as native
from qualify_native_shadow_workload import config, digest


def reserve_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def qualify_bound(binary):
    binary = Path(binary).resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="bound-native-shadow-") as temp:
        root = Path(temp)
        artifacts, states, work = [root / n for n in ("artifacts", "states", "work")]
        for folder in (artifacts, states, work):
            folder.mkdir(mode=0o700)
        token = secrets.token_hex(32)
        candidate_port, stable_port = reserve_port(), reserve_port()
        while stable_port == candidate_port:
            stable_port = reserve_port()

        def release(port, commit):
            selected = config(port, token)
            raw = json.dumps(selected, separators=(",", ":")).encode()
            result = {"commit": commit * 40, "artifact_sha256": digest(binary.read_bytes()),
                      "config_sha256": digest(raw)}
            directory = artifacts / policy.identity(result)
            directory.mkdir(mode=0o700)
            shutil.copyfile(binary, directory / "artifact")
            (directory / "artifact").chmod(0o700)
            (directory / "config").write_bytes(raw)
            (directory / "config").chmod(0o600)
            return result

        stable = release(stable_port, "a")
        candidate = release(candidate_port, "b")
        db = root / "policy.db"
        journal = policy.Journal(db, stable)
        journal.apply("stage", {"kind": "stage", "generation": 0, "actor": "operator",
                                "release": candidate, "basis_points": 1000}, int(time.time()))
        state = journal.read()
        candidate_id = next(f"work-{i}" for i in range(1000)
                            if policy.cohort(candidate, f"work-{i}", 1000))
        stable_id = next(f"work-{i}" for i in range(1000)
                         if not policy.cohort(candidate, f"work-{i}", 1000))
        manifest = root / "manifest"
        raw = policy.canonical({
            "schema_version": 1, "generation": state["generation"],
            "policy_state_sha256": digest(policy.canonical(state).encode()),
            "workloads": sorted([candidate_id, stable_id]), "shadow_only": True,
        }).encode()
        manifest.write_bytes(raw)
        manifest.chmod(0o600)
        cohort.start_cohort(db, stable, artifacts, manifest, digest(raw), states, work, "fixture")
        try:
            receipt_path = cohort.receipt_path(states, "fixture")
            selected = {"schema_version": 1, "cohort_id": "fixture",
                        "cohort_sha256": digest(receipt_path.read_bytes()),
                        "workload_id": candidate_id, "boot_id": bound.boot_id(), "port": candidate_port}
            binding = bound.Binding(selected, states, artifacts, db, stable)
            workdir = work / "fixture" / cohort.workload_key(candidate_id)
            deadline = time.monotonic() + 10
            while not (workdir / "shadow-receipt.json").exists():
                if time.monotonic() >= deadline:
                    raise RuntimeError("native candidate did not finish")
                binding.check()
                time.sleep(.025)
            result = native.collect(binding, work, token)
            assert result["observations"] == 6 and result["simulated_fills"] > 0
            assert result["process_attributed"] and result["receipt_matches_retained"]
            assert result["auth_challenges_refused"] and not result["live_ready"]
            assert not result["deployment_authorized"] and not result["execution_authorized"]
            assert token not in str(result)

            def refuse(call):
                try:
                    call()
                except (ValueError, OSError):
                    return
                raise AssertionError("unexpected native result admission")

            # Wrong selected token, work root, and candidate endpoint fail.
            refuse(lambda: native.collect(binding, work, "wrong-token-123456"))
            wrong_root = root / "wrong"
            wrong_root.mkdir(mode=0o700)
            (wrong_root / "fixture").mkdir(mode=0o700)
            (wrong_root / "fixture" / cohort.workload_key(candidate_id)).mkdir(mode=0o700)
            refuse(lambda: native.collect(binding, wrong_root, token))
            # Both workloads are real native processes; the stable port
            # must not be accepted for the selected candidate.
            wrong_port = bound.Binding(dict(selected, port=stable_port),
                                       states, artifacts, db, stable)
            refuse(lambda: native.collect(wrong_port, work, token))
            # The separately retained report and receipt must remain exact.
            report = workdir / "shadow-report.json"
            original = report.read_bytes()
            report.write_bytes(original + b" ")
            refuse(lambda: native.collect(binding, work, token))
            report.write_bytes(original)
            receipt = workdir / "shadow-receipt.json"
            original_receipt = receipt.read_bytes()
            changed = json.loads(original_receipt)
            changed["live_ready"] = True
            receipt.write_text(json.dumps(changed))
            refuse(lambda: native.collect(binding, work, token))
            receipt.write_bytes(original_receipt)
            receipt.chmod(0o644)
            refuse(lambda: native.collect(binding, work, token))
            receipt.chmod(0o600)
            assert native.collect(binding, work, token)["report_sha256"] == result["report_sha256"]
        finally:
            stopped = cohort.stop_cohort(states, "fixture")
            assert stopped["phase"] == "stopped"
        refuse(lambda: native.collect(binding, work, token))
        return result


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    print(json.dumps(qualify_bound(parser.parse_args().binary), sort_keys=True))
