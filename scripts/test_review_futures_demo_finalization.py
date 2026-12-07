"""Independent selections and post-attempt readback consistency."""
import copy
import unittest

import bundle_futures_demo_evidence as storage
import review_futures_demo_finalization as f
import review_futures_demo_operator as r
import test_review_futures_demo_archived_audit as fixtures


class FinalizationTests(unittest.TestCase):
    def setUp(self):
        prior = fixtures.ArchivedAuditTests()
        prior.setUp()
        self.args, self.inputs = prior.args, prior.inputs()
        self.selection = f.select(self.args, self.inputs)
        s = self.selection
        fresh = copy.deepcopy(prior.audit["paired_flat_audit"])
        for key, start in (("first_history_audit", s["confirmed_history_not_before_ms"] + 1000),
                           ("repeat_history_audit", s["confirmed_history_not_before_ms"] + 6000)):
            fresh[key]["income_audit"]["income_observation"].update(first_end_ms=start, second_end_ms=start+1000)
            fresh[key]["order_history_observation"].update(first_end_ms=start+2000, second_end_ms=start+3000)
        self.idle = {
            **dict.fromkeys(f.DENIED, False), **dict.fromkeys(f.IDLE_TRUE, True),
            "finalized_archive_version": f.IDLE_VERSION, "action": "inspect-finalized-archive",
            "identity": prior.preserved["identity"], "original_epoch": s["epoch"],
            "idle_epoch": s["epoch"], "original_session_id": s["session_id"],
            **{key: s[key] for key in ("archive_sha256", "archive_bytes", "order_count", "fill_count")},
        }
        self.receipt = {
            **dict.fromkeys(f.DENIED, False), **dict.fromkeys(f.TRUE, True),
            "finalization_version": f.VERSION, "action": "finalize-archived-flat",
            "confirmed_inspection_sha256": self.args.inspection_sha256,
            "confirmed_history_selection_sha256": s["confirmed_history_selection_sha256"],
            "confirmed_history_not_before_ms": s["confirmed_history_not_before_ms"],
            "fresh_paired_audit": fresh, "finalized_inspection": copy.deepcopy(self.idle),
            "removed_orders": s["order_count"], "removed_fills": s["fill_count"],
        }
        self.args.finalization_exit_code = self.args.readback_exit_code = 0

    def verify(self):
        raw, readback = map(storage.encoded, (self.receipt, self.idle))
        self.args.finalization_sha256, self.args.readback_sha256 = map(r.sha, (raw, readback))
        return f.verify(self.args, self.inputs, raw, readback)

    def refuse(self, pattern):
        with self.assertRaisesRegex(r.Refusal, pattern):
            self.verify()

    def test_selection_and_receipt_never_authorize_restart(self):
        self.assertTrue(self.selection["dedicated_account_confirmation_required"])
        result = self.verify()
        self.assertTrue(result["separately_pinned_readback_matches"])
        for flag in f.DENIED:
            self.assertIs(result[flag], False)
        self.assertIs(result["automatic_retry_allowed"], False)
        self.assertEqual(result, self.verify())

    def test_replacement_epoch_or_archive_drift(self):
        self.idle["idle_epoch"] += 1
        self.refuse("idle_epoch")
        self.idle["idle_epoch"] -= 1
        self.idle["archive_sha256"] = "a" * 64
        self.refuse("archive_sha256")

    def test_count_and_history_selection(self):
        self.receipt["removed_fills"] += 1
        self.refuse("removed_fills")
        self.receipt["removed_fills"] -= 1
        self.receipt["confirmed_history_selection_sha256"] = "f" * 64
        self.refuse("confirmed_history_selection_sha256")

    def test_fresh_history_cannot_reuse_prior_receipt(self):
        self.receipt["fresh_paired_audit"] = r.decode_artifact(self.inputs[-1])["paired_flat_audit"]
        self.refuse("fresh history overlaps")

    def test_repin_tampered_authority_and_independent_status(self):
        for flag in f.DENIED:
            self.receipt[flag] = True
            self.refuse(flag)
            self.receipt[flag] = False
        self.args.readback_exit_code = 1
        self.refuse("readback process status")
        self.args.readback_exit_code = 0
        self.args.finalization_exit_code = 1
        self.refuse("finalization process status")

    def test_reported_transition_and_sequences_must_agree(self):
        for flag in f.TRUE:
            self.receipt[flag] = False
            self.refuse(flag)
            self.receipt[flag] = True

if __name__ == "__main__":
    unittest.main()
