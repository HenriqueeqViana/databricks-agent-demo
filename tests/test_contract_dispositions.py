"""Tests for the contract machinery: every on_violation disposition, the
recency dedup, and no drift between the committed SQL and the generator.

The disposition tests build a small synthetic input table in the workspace, run
the *generated* transform against it (so the same code path prod uses is
exercised), assert the outcome, and tear the objects down. This is what the
cross-review asked for: coverage of drop/quarantine/fail/fix and, specifically,
a case where the newest row for an order_id ALSO violates a quality rule.

Run:  python -m unittest discover -s tests
"""
from __future__ import annotations

import os
import sys
import unittest
from unittest import mock

PIPELINES = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "pipelines")
sys.path.insert(0, PIPELINES)

import databricks_sql   # noqa: E402
import data_contract    # noqa: E402
import run_pipeline     # noqa: E402
from data_contract import Rule  # noqa: E402

# Namespaced scratch objects (dropped in tearDown).
INPUT = "meetup_demo.silver._test_orders_input"
VIEW = "meetup_demo.silver._test_orders_transformed"
T_SILVER = "meetup_demo.silver._test_orders_silver"
T_QUAR = "meetup_demo.silver._test_orders_quarantine"

# Synthetic contract exercising every disposition.
DISPO_CONTRACT = [
    Rule(name="order_status_lowercase", column="order_status",
         on_violation="fix", fix_expr="lower(order_status)"),
    Rule(name="price_nonpositive", column="price",
         on_violation="quarantine", violation_expr="price IS NULL OR price <= 0"),
    Rule(name="junk_seller", column="seller_state",
         on_violation="drop", violation_expr="seller_state = 'XX'"),
]

COLS = data_contract.OUTPUT_COLUMNS  # 14 source columns, in order


def _row(**over):
    """Build one input row as a SELECT projection; all columns are strings."""
    defaults = {c: None for c in COLS}
    defaults.update(over)
    parts = []
    for c in COLS:
        v = defaults[c]
        parts.append(f"CAST(NULL AS STRING) AS {c}" if v is None else f"'{v}' AS {c}")
    return "SELECT " + ", ".join(parts)


def _create_input(rows):
    body = "\nUNION ALL\n".join(rows)
    databricks_sql.run(f"CREATE OR REPLACE TABLE {INPUT} AS {body}")


def _run_transform(contract):
    sql = data_contract.render_sql(contract, source=INPUT, view=VIEW,
                                   silver=T_SILVER, quarantine=T_QUAR)
    for stmt in run_pipeline.split_statements(sql):
        databricks_sql.run(stmt)


def _drop_all():
    for obj, kind in ((T_SILVER, "TABLE"), (T_QUAR, "TABLE"),
                      (VIEW, "VIEW"), (INPUT, "TABLE")):
        try:
            databricks_sql.run(f"DROP {kind} IF EXISTS {obj}")
        except databricks_sql.SqlError:
            pass


class TestGeneratedSql(unittest.TestCase):
    """Pure string checks on the generator -- no warehouse needed."""

    def test_all_dispositions_shape_the_sql(self):
        contract = [
            Rule(name="fix_status", column="order_status", on_violation="fix",
                 fix_expr="lower(order_status)"),
            Rule(name="q_price", column="price", on_violation="quarantine",
                 violation_expr="price <= 0"),
            Rule(name="d_junk", column="seller_state", on_violation="drop",
                 violation_expr="seller_state = 'XX'"),
            Rule(name="f_freight", column="freight_value", on_violation="fail",
                 violation_expr="freight_value < 0"),
        ]
        sql = data_contract.render_sql(contract)
        # fix applied in place
        self.assertIn("lower(order_status) AS order_status", sql)
        # quarantine rule becomes a reason
        self.assertIn("THEN 'q_price'", sql)
        # drop rule becomes the _is_dropped predicate and is filtered out
        self.assertIn("(seller_state = 'XX') AS _is_dropped", sql)
        self.assertIn("WHERE NOT _is_dropped", sql)
        # recency is the primary dedup key
        self.assertIn("ORDER BY order_purchase_timestamp DESC NULLS LAST", sql)
        # fail rule does NOT leak into the quarantine reasons
        self.assertNotIn("THEN 'f_freight'", sql)
        # ... it lives in the fail check instead
        fc = data_contract.fail_check_sql(contract)
        self.assertIsNotNone(fc)
        self.assertIn("freight_value < 0", fc)
        self.assertIn("f_freight", fc)

    def test_no_fail_rules_means_no_fail_check(self):
        self.assertIsNone(data_contract.fail_check_sql(data_contract.FALLBACK_ORDERS))

    def test_committed_sql_matches_generator(self):
        """pipelines/silver_orders.sql must equal render_sql(FALLBACK) so the
        readable file can never drift from the code that actually runs."""
        path = os.path.join(PIPELINES, "silver_orders.sql")
        with open(path, "r", encoding="utf-8") as fh:
            committed = fh.read()
        self.assertEqual(committed, data_contract.render_sql(data_contract.FALLBACK_ORDERS),
                         "silver_orders.sql is stale; regenerate with "
                         "`python pipelines/data_contract.py > pipelines/silver_orders.sql`")


def _fake_result(columns, rows):
    return {"columns": list(columns), "rows": [list(r) for r in rows]}


class TestRulesFromTable(unittest.TestCase):
    """Parse a realistic data_contracts-shaped result -- the production path.

    The real table does not exist in this workspace, so databricks_sql.run is
    mocked with a plausible schema/rows. No warehouse is used.
    """

    SCHEMA = ["dataset", "rule_name", "column_name", "on_violation", "violation_expr", "fix_expr"]
    ROWS = [
        ["orders", "customer_id_null", "customer_id", "quarantine", "customer_id IS NULL", None],
        ["orders", "price_nonpositive", "price", "quarantine", "price <= 0", None],
        ["orders", "junk_seller", "seller_state", "drop", "seller_state = 'XX'", None],
        ["orders", "negative_freight", "freight_value", "fail", "freight_value < 0", None],
        ["orders", "status_lowercase", "order_status", "fix", None, "lower(order_status)"],
    ]

    def _patch(self, columns=None, rows=None):
        return mock.patch.object(
            data_contract.databricks_sql, "run",
            return_value=_fake_result(columns or self.SCHEMA, rows if rows is not None else self.ROWS))

    def test_parses_realistic_schema_into_rules(self):
        with self._patch():
            rules = data_contract._rules_from_table()
        by_name = {r["name"]: r for r in rules}
        self.assertEqual(len(rules), 5)
        self.assertEqual(by_name["customer_id_null"]["column"], "customer_id")
        self.assertEqual({r["on_violation"] for r in rules},
                         {"quarantine", "drop", "fail", "fix"})
        fix = [r for r in rules if r["on_violation"] == "fix"][0]
        self.assertEqual(fix["fix_expr"], "lower(order_status)")
        q = [r for r in rules if r["on_violation"] == "quarantine"]
        self.assertTrue(all("violation_expr" in r for r in q))
        # The parsed rules must render into valid-looking SQL end to end.
        sql = data_contract.render_sql(rules)
        self.assertIn("lower(order_status) AS order_status", sql)
        self.assertIn("(seller_state = 'XX') AS _is_dropped", sql)
        self.assertIsNotNone(data_contract.fail_check_sql(rules))

    def test_load_orders_contract_reads_table_when_present(self):
        # run() answers both the DESCRIBE probe and the SELECT with a valid result,
        # so the table reads as present and is parsed.
        with self._patch():
            rules, source = data_contract.load_orders_contract()
        self.assertEqual(source, "table")
        self.assertEqual(len(rules), 5)

    def test_empty_contract_for_dataset_raises(self):
        with self._patch(rows=[]):
            with self.assertRaisesRegex(ValueError, "no rows for dataset"):
                data_contract._rules_from_table()

    def test_unknown_disposition_raises(self):
        rows = [["orders", "bad_rule", "price", "banish", "price <= 0", None]]
        with self._patch(rows=rows):
            with self.assertRaisesRegex(ValueError, "unknown on_violation"):
                data_contract._rules_from_table()

    def test_missing_name_raises(self):
        # No name-ish column at all -> rule name cannot be resolved.
        cols = ["dataset", "column_name", "on_violation", "violation_expr"]
        rows = [["orders", "price", "quarantine", "price <= 0"]]
        with self._patch(columns=cols, rows=rows):
            with self.assertRaisesRegex(ValueError, "missing a rule name"):
                data_contract._rules_from_table()

    def test_missing_column_raises(self):
        rows = [["orders", "some_rule", None, "quarantine", "price <= 0", None]]
        with self._patch(rows=rows):
            with self.assertRaisesRegex(ValueError, "missing a target column"):
                data_contract._rules_from_table()

    def test_fix_without_expression_raises(self):
        rows = [["orders", "status_fix", "order_status", "fix", None, None]]
        with self._patch(rows=rows):
            with self.assertRaisesRegex(ValueError, "no fix expression"):
                data_contract._rules_from_table()

    def test_expectation_without_expression_raises(self):
        rows = [["orders", "price_rule", "price", "quarantine", None, None]]
        with self._patch(rows=rows):
            with self.assertRaisesRegex(ValueError, "no violation expression"):
                data_contract._rules_from_table()


class TestGeneratorValidation(unittest.TestCase):
    """Fail-fast validation in the SQL generator -- no warehouse needed."""

    def test_fix_rule_on_unknown_column_raises(self):
        bad = [Rule(name="fix_ghost", column="not_a_column",
                    on_violation="fix", fix_expr="upper(not_a_column)")]
        with self.assertRaisesRegex(ValueError, "unknown column"):
            data_contract.render_sql(bad)

    def test_duplicate_fix_column_raises(self):
        dup = [
            Rule(name="fix_a", column="order_status", on_violation="fix",
                 fix_expr="lower(order_status)"),
            Rule(name="fix_b", column="order_status", on_violation="fix",
                 fix_expr="upper(order_status)"),
        ]
        with self.assertRaisesRegex(ValueError, "multiple fix rules"):
            data_contract.render_sql(dup)

    def test_unknown_on_violation_raises_via_render(self):
        bad = [Rule(name="mystery", column="price",
                    on_violation="banish", violation_expr="price <= 0")]
        with self.assertRaisesRegex(ValueError, "unknown on_violation"):
            data_contract.render_sql(bad)

    def test_nonfix_rule_on_unknown_column_raises_via_render(self):
        # A quarantine (non-fix) rule on a bogus column used to slip through
        # unvalidated and silently vanish from the SQL.
        bad = [Rule(name="ghost_q", column="not_a_column",
                    on_violation="quarantine", violation_expr="1=1")]
        with self.assertRaisesRegex(ValueError, "unknown column"):
            data_contract.render_sql(bad)

    def test_validation_also_runs_in_fail_check(self):
        bad_col = [Rule(name="ghost_f", column="not_a_column",
                        on_violation="fail", violation_expr="1=1")]
        with self.assertRaisesRegex(ValueError, "unknown column"):
            data_contract.fail_check_sql(bad_col)
        bad_disp = [Rule(name="mystery", column="price",
                         on_violation="banish", violation_expr="price <= 0")]
        with self.assertRaisesRegex(ValueError, "unknown on_violation"):
            data_contract.fail_check_sql(bad_disp)

    def test_validate_rules_accepts_the_fallback(self):
        # Sanity: the real contract must pass validation unchanged.
        data_contract.validate_rules(data_contract.FALLBACK_ORDERS)

    def test_rule_name_with_apostrophe_is_escaped(self):
        tricky = [Rule(name="o'brien's rule", column="price",
                       on_violation="quarantine", violation_expr="price <= 0")]
        sql = data_contract.render_sql(tricky)
        # The apostrophes must be doubled inside the SQL string literal.
        self.assertIn("THEN 'o''brien''s rule'", sql)
        self.assertNotIn("THEN 'o'brien", sql)

    def test_fail_rule_name_with_apostrophe_is_escaped(self):
        tricky = [Rule(name="don't ship", column="freight_value",
                       on_violation="fail", violation_expr="freight_value < 0")]
        fc = data_contract.fail_check_sql(tricky)
        self.assertIn("'don''t ship' AS rule", fc)


class TestDispositionsLive(unittest.TestCase):
    """End-to-end: generated transform over a crafted input table."""

    def setUp(self):
        # A: newest row VIOLATES price; older row is clean  -> A must NOT reach silver.
        # B: newest clean, older clean                      -> newest kept, older duplicate.
        # C: single clean row (status upper-cased in input) -> silver, status fixed.
        # D: drop rule hit                                  -> absent from both tables.
        rows = [
            _row(order_id="A", order_status="DELIVERED", order_purchase_timestamp="2024-05-10 09:00:00",
                 price="-5", freight_value="1", customer_id="ca", seller_state="SP"),   # newest, dirty
            _row(order_id="A", order_status="DELIVERED", order_purchase_timestamp="2024-05-01 09:00:00",
                 price="10", freight_value="1", customer_id="ca", seller_state="SP"),   # older, clean
            _row(order_id="B", order_status="SHIPPED", order_purchase_timestamp="2024-06-10 09:00:00",
                 price="20", freight_value="2", customer_id="cb", seller_state="SP"),   # newest, clean
            _row(order_id="B", order_status="SHIPPED", order_purchase_timestamp="2024-06-01 09:00:00",
                 price="30", freight_value="2", customer_id="cb", seller_state="SP"),   # older, clean
            _row(order_id="C", order_status="DELIVERED", order_purchase_timestamp="2024-07-01 09:00:00",
                 price="5", freight_value="3", customer_id="cc", seller_state="SP"),    # clean single
            _row(order_id="D", order_status="DELIVERED", order_purchase_timestamp="2024-07-02 09:00:00",
                 price="7", freight_value="3", customer_id="cd", seller_state="XX"),    # dropped
        ]
        _create_input(rows)
        _run_transform(DISPO_CONTRACT)

    def tearDown(self):
        _drop_all()

    def _silver_ids(self):
        res = databricks_sql.run(f"SELECT order_id FROM {T_SILVER} ORDER BY order_id")
        return [r[0] for r in res["rows"]]

    def _quar(self):
        res = databricks_sql.run(
            f"SELECT order_id, reject_reason FROM {T_QUAR} ORDER BY order_id, reject_reason")
        return [(r[0], r[1]) for r in res["rows"]]

    def test_newest_dirty_row_removes_order_from_silver(self):
        # A's newest row violates price, so A has NO clean representative in silver.
        self.assertNotIn("A", self._silver_ids())
        quar = self._quar()
        # A's newest (dirty) -> price reason; A's older (recency loser) -> duplicate.
        self.assertIn(("A", "price_nonpositive"), quar)
        self.assertIn(("A", "duplicate_order_id"), quar)

    def test_clean_newest_row_kept_and_status_fixed(self):
        self.assertEqual(self._silver_ids(), ["B", "C"])
        # B kept the newest (2024-06-10), older is a duplicate.
        b_ts = databricks_sql.scalar(
            f"SELECT order_purchase_timestamp FROM {T_SILVER} WHERE order_id='B'")
        self.assertTrue(str(b_ts).startswith("2024-06-10"))
        self.assertIn(("B", "duplicate_order_id"), self._quar())
        # fix rule lower-cased the status.
        c_status = databricks_sql.scalar(f"SELECT order_status FROM {T_SILVER} WHERE order_id='C'")
        self.assertEqual(c_status, "delivered")

    def test_dropped_row_is_in_neither_table(self):
        self.assertNotIn("D", self._silver_ids())
        self.assertNotIn("D", [oid for oid, _ in self._quar()])

    def test_row_accounting_excludes_only_dropped(self):
        silver = int(databricks_sql.scalar(f"SELECT count(*) FROM {T_SILVER}"))
        quar = int(databricks_sql.scalar(f"SELECT count(*) FROM {T_QUAR}"))
        total = int(databricks_sql.scalar(f"SELECT count(*) FROM {INPUT}"))
        # 6 input rows, 1 dropped (D) -> 5 accounted for across the two tables.
        self.assertEqual(silver + quar, total - 1)


class TestFailDisposition(unittest.TestCase):
    """A 'fail' rule must abort the run when any row violates it."""

    def setUp(self):
        _create_input([
            _row(order_id="E", order_purchase_timestamp="2024-08-01 09:00:00",
                 price="5", freight_value="-9", customer_id="ce", seller_state="SP"),
        ])

    def tearDown(self):
        _drop_all()

    def test_enforce_fail_rules_raises_on_violation(self):
        fail_contract = [Rule(name="negative_freight", column="freight_value",
                              on_violation="fail", violation_expr="freight_value < 0")]
        original = data_contract.fail_check_sql
        try:
            # Point the fail check at the crafted input rather than the real source.
            data_contract.fail_check_sql = lambda rules: original(rules, source=INPUT)
            with self.assertRaises(RuntimeError):
                run_pipeline.enforce_fail_rules(fail_contract)
        finally:
            data_contract.fail_check_sql = original

    def test_no_fail_rows_does_not_raise(self):
        clean_contract = [Rule(name="negative_freight", column="freight_value",
                               on_violation="fail", violation_expr="freight_value > 1000")]
        original = data_contract.fail_check_sql
        try:
            data_contract.fail_check_sql = lambda rules: original(rules, source=INPUT)
            run_pipeline.enforce_fail_rules(clean_contract)  # must not raise
        finally:
            data_contract.fail_check_sql = original


if __name__ == "__main__":
    unittest.main(verbosity=2)
