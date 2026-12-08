"""Signed production gate review using disposable real Ed25519 keys."""
import argparse
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import canary_audit as audit
import production_release_gate as gate
import signed_production_gates as signed

COMMIT = "a" * 40
RELEASE = "b" * 64


class SignedGateTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="signed-gates-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.dossier_root = self.root / "dossier"
        self.dossier_root.mkdir(mode=0o700)
        self.keys = {}
        self.registry_value = {"schema_version": 1, "namespace": "release-team", "reviewers": []}
        names = list(gate.GATES)
        for reviewer, allowed in (("alice", names[:7]), ("bob", names[7:])):
            path = self.root / (reviewer + ".key")
            subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", str(path)],
                           check=True, capture_output=True, timeout=5)
            pem = subprocess.check_output(["openssl", "pkey", "-in", str(path), "-pubout"], timeout=5)
            der = subprocess.check_output(["openssl", "pkey", "-in", str(path), "-pubout", "-outform", "DER"], timeout=5)
            self.keys[reviewer] = path
            self.registry_value["reviewers"].append({
                "identity": reviewer, "key_sha256": signed.sha(der), "public_key_pem": pem.decode(),
                "gates": allowed,
            })
        gates = {}
        for i, (name, kind) in enumerate(gate.GATES.items()):
            raw = ("disposable fixture only: " + name).encode()
            path = self.dossier_root / (name + ".txt")
            path.write_bytes(raw)
            gates[name] = {"kind": kind, "status": "passed",
                           "reviewer": "alice" if i < 7 else "bob",
                           "evidence": path.name, "sha256": signed.sha(raw)}
        self.dossier = {"schema_version": 1, "commit": COMMIT, "release_sha256": RELEASE, "gates": gates}
        self.args = argparse.Namespace(manifest=self.dossier_root / "dossier.json",
            registry=self.root / "registry.json", bundle=self.root / "bundle.json",
            commit=COMMIT, release_sha256=RELEASE)
        self.write_inputs()

    def write_inputs(self):
        for attr, value in (("manifest", self.dossier), ("registry", self.registry_value)):
            raw = audit.canonical(value)
            getattr(self.args, attr).write_bytes(raw)
            setattr(self.args, attr + "_sha256", signed.sha(raw))

    def sign(self, message, reviewer):
        data, signature = self.root / "message", self.root / "signature"
        data.write_bytes(message)
        subprocess.run(["openssl", "pkeyutl", "-sign", "-rawin", "-inkey", str(self.keys[reviewer]),
                        "-in", str(data), "-out", str(signature)], check=True, capture_output=True, timeout=5)
        return signature.read_bytes().hex()

    def signed_bundle(self):
        selected, reviewers = signed.registry(audit.canonical(self.registry_value))
        signatures = {}
        for name, row in self.dossier["gates"].items():
            statement = signed.review_statement(self.dossier, self.args.manifest_sha256,
                self.args.registry_sha256, selected, reviewers, name)
            signatures[name] = self.sign(signed.message(statement), row["reviewer"])
        return {"schema_version": 1, "namespace": selected["namespace"],
                "registry_sha256": self.args.registry_sha256, "manifest_sha256": self.args.manifest_sha256,
                "commit": COMMIT, "release_sha256": RELEASE, "signatures": signatures}

    def write_bundle(self, value):
        raw = audit.canonical(value)
        self.args.bundle.write_bytes(raw)
        self.args.bundle_sha256 = signed.sha(raw)

    def verify(self):
        return signed.verify(self.args)

    def test_exact_dossier_two_reviewers_all_signatures(self):
        self.write_bundle(self.signed_bundle())
        result = self.verify()
        self.assertEqual(result["gate_count"], len(gate.GATES))
        self.assertEqual(result["reviewer_count"], 2)
        self.assertEqual(set(result["gates"]), set(gate.GATES))
        self.assertTrue(result["all_gate_signatures_verified"])
        for flag in ("production_qualified", "deployment_authorized", "trading_authorized",
                     "evidence_truth_attested", "independent_human_review_attested", "external_custody_attested"):
            self.assertIs(result[flag], False)

    def test_signer_scope_not_just_reviewer_name(self):
        self.dossier["gates"]["workspace_ci"]["reviewer"] = "bob"
        self.write_inputs()
        self.args.gate = "workspace_ci"
        with self.assertRaises(ValueError):
            signed.prepare(self.args)

    def test_missing_extra_and_invalid_signature_encodings(self):
        complete = self.signed_bundle()
        for change in ("missing", "extra", "uppercase", "short", "bool"):
            value = copy.deepcopy(complete)
            rows = value["signatures"]
            if change == "missing":
                del rows["workspace_ci"]
            elif change == "extra":
                rows["other"] = "a" * 128
            elif change == "uppercase":
                rows["workspace_ci"] = "A" * 128
            elif change == "short":
                rows["workspace_ci"] = "ab"
            else:
                rows["workspace_ci"] = True
            self.write_bundle(value)
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.verify()

    def test_signature_swap_between_same_reviewer_gates_refuses(self):
        value = self.signed_bundle()
        rows = value["signatures"]
        rows["workspace_ci"], rows["binance_testnet_startup"] = (
            rows["binance_testnet_startup"], rows["workspace_ci"])
        self.write_bundle(value)
        with self.assertRaises(ValueError):
            self.verify()

    def test_wrong_key_signature_refuses(self):
        value = self.signed_bundle()
        self.args.gate = "workspace_ci"
        value["signatures"]["workspace_ci"] = self.sign(signed.prepare(self.args), "bob")
        self.write_bundle(value)
        with self.assertRaises(ValueError):
            self.verify()

    def test_changed_evidence_refuses_even_with_repinning(self):
        value = self.signed_bundle()
        row = self.dossier["gates"]["workspace_ci"]
        data = b"changed fixture"
        (self.dossier_root / row["evidence"]).write_bytes(data)
        self.write_bundle(value)
        with self.assertRaises(ValueError):
            self.verify()
        row["sha256"] = signed.sha(data)
        self.write_inputs()
        value["manifest_sha256"] = self.args.manifest_sha256
        self.write_bundle(value)
        with self.assertRaises(ValueError):
            self.verify()

    def test_changed_registry_cannot_reuse_signatures(self):
        value = self.signed_bundle()
        self.registry_value["namespace"] = "other-team"
        self.write_inputs()
        value.update(namespace="other-team", registry_sha256=self.args.registry_sha256)
        self.write_bundle(value)
        with self.assertRaises(ValueError):
            self.verify()

    def test_independent_pins_refuse_substitutions(self):
        self.write_bundle(self.signed_bundle())
        for name in ("manifest_sha256", "registry_sha256", "bundle_sha256", "release_sha256", "commit"):
            original = getattr(self.args, name)
            setattr(self.args, name, "e" * len(original))
            with self.subTest(name=name), self.assertRaises(ValueError):
                self.verify()
            setattr(self.args, name, original)

    def test_registry_duplicate_keys_identity_scope_and_coverage(self):
        for change in ("key", "name", "unknown", "duplicate", "uncovered", "boolean"):
            value = copy.deepcopy(self.registry_value)
            a, b = value["reviewers"]
            if change == "key":
                b["key_sha256"] = a["key_sha256"]
            elif change == "name":
                b["identity"] = a["identity"]
            elif change == "unknown":
                a["gates"].append("unknown")
            elif change == "duplicate":
                a["gates"].append(a["gates"][0])
            elif change == "uncovered":
                a["gates"].pop()
            else:
                value["schema_version"] = True
            with self.subTest(change=change), self.assertRaises(ValueError):
                signed.registry(audit.canonical(value))

    def test_blocked_and_duplicate_evidence_refuses_preparation(self):
        self.args.gate = "workspace_ci"
        self.dossier["gates"]["binance_testnet_startup"]["status"] = "blocked"
        self.write_inputs()
        with self.assertRaises(ValueError):
            signed.prepare(self.args)
        self.dossier["gates"]["binance_testnet_startup"]["status"] = "passed"
        self.dossier["gates"]["binance_testnet_startup"].update({
            key: self.dossier["gates"]["workspace_ci"][key] for key in ("evidence", "sha256")})
        self.write_inputs()
        with self.assertRaises(ValueError):
            signed.prepare(self.args)

    def test_file_mutation_during_signature_check_refuses(self):
        self.write_bundle(self.signed_bundle())
        original = audit.verify_signature
        def mutate(*args):
            result = original(*args)
            path = self.dossier_root / self.dossier["gates"]["workspace_ci"]["evidence"]
            path.write_bytes(b"modified")
            return result
        with patch.object(audit, "verify_signature", side_effect=mutate), self.assertRaises(ValueError):
            self.verify()

    def test_final_symlinks_and_bundle_duplicate_keys_refuse(self):
        self.write_bundle(self.signed_bundle())
        original = self.args.bundle
        moved = self.root / "moved.json"
        original.rename(moved)
        original.symlink_to(moved)
        with self.assertRaises(OSError):
            self.verify()
        original.unlink()
        original.write_bytes(b'{"schema_version":1,"schema_version":1}')
        self.args.bundle_sha256 = signed.sha(original.read_bytes())
        with self.assertRaises(ValueError):
            self.verify()

    def test_signature_bundle_cross_release_binding_and_unknown_fields(self):
        value = self.signed_bundle()
        for key, altered in (("commit", "c"*40), ("release_sha256", "c"*64),
                             ("namespace", "other"), ("extra", False)):
            changed = dict(value, **{key: altered})
            self.write_bundle(changed)
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.verify()

    def test_cli_preparation_verification_and_exclusive_output(self):
        self.write_bundle(self.signed_bundle())
        script = Path(signed.__file__).resolve()
        common = [sys.executable, "-B", str(script)]
        for name in ("manifest", "manifest_sha256", "commit", "release_sha256", "registry", "registry_sha256"):
            common.extend(("--" + name.replace("_", "-"), str(getattr(self.args, name))))
        message_path = self.root / "prepared-message"
        cmd = common + ["prepare", "--gate", "workspace_ci", "--output", str(message_path)]
        subprocess.run(cmd, check=True, capture_output=True, timeout=20)
        self.args.gate = "workspace_ci"
        self.assertEqual(message_path.read_bytes(), signed.prepare(self.args))
        self.assertEqual(message_path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(subprocess.run(cmd, capture_output=True, timeout=20).returncode, 1)
        output = self.root / "verification.json"
        verify = common + ["verify", "--bundle", str(self.args.bundle),
                           "--bundle-sha256", self.args.bundle_sha256, "--output", str(output)]
        subprocess.run(verify, check=True, capture_output=True, timeout=20)
        result = json.loads(output.read_bytes())
        self.assertTrue(result["all_gate_signatures_verified"])
        self.assertFalse(result["deployment_authorized"])
        before = output.read_bytes()
        self.assertEqual(subprocess.run(verify, capture_output=True, timeout=20).returncode, 1)
        self.assertEqual(output.read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
