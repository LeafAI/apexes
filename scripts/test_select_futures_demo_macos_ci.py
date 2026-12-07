import unittest

from select_futures_demo_macos_ci import required, EXACT, PREFIX, SCRIPT_NAMES


class NativeSelectionTests(unittest.TestCase):
    def test_each_relevant_path(self):
        for path in sorted(EXACT | {b"scripts/" + name for name in SCRIPT_NAMES}
                           | {p + b"fixture.rs" for p in PREFIX}):
            with self.subTest(path=path):
                self.assertTrue(required(path + b"\0"))

    def test_unrelated_changes_do_not_require_native(self):
        for data in (b"", b"README.md\0", b"docs/superpowers/specs/example.md\0",
                     b"scripts/check_monitoring.sh\0", b"crates/apexes-ui/src/lib.rs\0"):
            self.assertFalse(required(data))

    def test_demo_example_and_conversion_changes_require_native(self):
        for path in (b"deploy/strategy.futures-demo.example.drift",
                     b"crates/apexes-strategy/src/drift_dsl/convert.rs",
                     b"crates/apexes-strategy/src/drift_dsl/strategy.rs",
                     b"crates/apexes-strategy/tests/futures_drift_intents.rs"):
            self.assertTrue(required(path + b"\0"))
        self.assertFalse(required(b"deploy/strategy.example.drift\0"))

    def test_git_null_paths_preserve_whitespace(self):
        self.assertTrue(required(b"docs/strange\npath.md\0Cargo.lock\0"))
        self.assertFalse(required(b"docs/Cargo.lock\0scripts/nested/stage_futures_demo_native.py\0"))

    def test_invalid_inputs_refused(self):
        for raw in (b"Cargo.lock", b"\0", b"../Cargo.lock\0", b"/Cargo.lock\0", b"Cargo.lock\0../bad\0"):
            with self.assertRaises(ValueError):
                required(raw)


if __name__ == "__main__":
    unittest.main()
