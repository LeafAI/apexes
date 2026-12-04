"""Strict public metric accounting for a settled synthetic shutdown."""
import unittest

import qualify_trace_queue as qualification
from test_qualify_trace_export import metrics


def fixture():
    raw = metrics(0,0,0,0)
    for name, old, new in [
        ("export_worker_active", 1, 0),
        ("dropped_spans_total", 0, 5),
        ("queue_admitted_spans_total", 0, 1024),
        ("queue_full_spans_total", 0, 3),
        ("queue_closed_spans_total", 0, 2),
        ("queue_abandoned_spans_total", 0, 1024),
    ]:
        raw = raw.replace(f"apexes_trace_{name} {old}\n".encode(),
                          f"apexes_trace_{name} {new}\n".encode())
    return raw


class QueueReceiptTests(unittest.TestCase):
    def test_settled_exact_counts(self):
        raw=fixture()
        receipt=qualification.reconcile(raw)
        self.assertEqual(receipt,qualification.reconcile(raw))
        self.assertEqual(receipt["admitted"]+receipt["full"]+receipt["closed"],
                         receipt["observation_attempts"])
        self.assertEqual(receipt["admitted"],receipt["abandoned"])
        self.assertEqual(receipt["attempted_export_spans"],0)
        self.assertFalse(receipt["production_delivery_qualified"])

    def test_all_wrong_counter_samples_refused(self):
        raw=fixture()
        for line in raw.splitlines():
            if not line.startswith(b"apexes_trace_"):
                continue
            key, value = line.split()
            altered = raw.replace(line+b"\n", key+b" "+str(int(value)+1).encode()+b"\n")
            with self.subTest(key=key),self.assertRaises(ValueError):
                qualification.reconcile(altered)

    def test_missing_and_duplicate_accounting_fields_refused(self):
        raw=fixture()
        for line in raw.splitlines(keepends=True):
            if b"queue_" in line:
                with self.subTest(line=line),self.assertRaises(ValueError):
                    qualification.reconcile(raw.replace(line,b""))
                with self.assertRaises(ValueError):
                    qualification.reconcile(raw+line)


if __name__=="__main__":
    unittest.main()
