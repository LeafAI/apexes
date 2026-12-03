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
        self.assertIn("ems_schema_migrations", sql)
        self.assertEqual(
            fixture.EMS_MIGRATION_CHECKSUM,
            "b8b3fa718d55e2273083eebb467ff43f7255c4b6da7076c9c43716e1bf2bc10a",
        )
        self.assertIn("ems_schema_migrations", sql)
        self.assertIn(f"decode('{fixture.EMS_MIGRATION_CHECKSUM}'", fixture.SEED)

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
