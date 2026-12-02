"""Fail-closed extraction and fixture guard regressions."""
import unittest

import postgres_execution_fixture as fixture


class FixtureTests(unittest.TestCase):
    def test_schema_is_extracted_from_runtime(self):
        sql = fixture.schema()
        for table in fixture.TABLES:
            self.assertIn("CREATE TABLE IF NOT EXISTS " + table, sql)
        self.assertIn("idx_parent_scoped_intent", sql)
        self.assertIn("idx_parent_children_dispatch", sql)
        self.assertIn("UNIQUE(account_id, operation)", sql)

    def test_missing_or_ambiguous_literal_refused(self):
        for source in ("", 'sqlx::query("ALTER TABLE x")' * 2):
            with self.assertRaises(RuntimeError):
                fixture.query(source, "ALTER TABLE x")
        with self.assertRaises(RuntimeError):
            fixture.constant("", "DDL")

    def test_relationship_refusal(self):
        class FakeCluster:
            def __init__(self, answers):
                self.answers = iter(answers)

            def sql(self, _):
                return next(self.answers)

        for answers in (["0"], ["1", "0"]):
            with self.assertRaises(RuntimeError):
                fixture.qualify_relationships(FakeCluster(answers))
        self.assertTrue(all(fixture.qualify_relationships(
            FakeCluster(["1", "1"])).values()))


if __name__ == "__main__":
    unittest.main()
