"""Assertions that the silver orders tables honour the data contract.

These are real data checks run against the live Databricks tables produced by
pipelines/silver_orders.sql -- not "did the job run" smoke tests. Each one
mirrors a check in scripts/verify.sql or a requirement in tasks/silver_orders.md.

Run:  python -m unittest discover -s tests
(Requires DATABRICKS_CONFIG_FILE in the environment; see pipelines/databricks_sql.py.)
"""
from __future__ import annotations

import os
import sys
import unittest

# Make the pipeline helper importable without packaging.
PIPELINES = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "pipelines")
sys.path.insert(0, PIPELINES)

import databricks_sql  # noqa: E402
import data_contract    # noqa: E402
import run_pipeline     # noqa: E402

SILVER = "meetup_demo.silver.orders"
QUARANTINE = "meetup_demo.silver.orders_quarantine"
SOURCE = "parquet.`/Volumes/meetup_demo/bronze/landing/orders.parquet`"

EXPECTED_REASONS = {
    "customer_id_null",
    "price_null_or_nonpositive",
    "future_purchase_timestamp",
    "duplicate_order_id",
}


def count(sql_from_where: str) -> int:
    return int(databricks_sql.scalar(f"SELECT count(*) FROM {sql_from_where}"))


class TestSilverOrders(unittest.TestCase):
    # --- verify.sql: every count must be zero -------------------------------

    def test_no_duplicate_order_ids(self):
        dupes = int(databricks_sql.scalar(
            f"SELECT count(*) - count(DISTINCT order_id) FROM {SILVER}"))
        self.assertEqual(dupes, 0, "silver.orders has duplicate order_id values")

    def test_price_is_valid(self):
        self.assertEqual(
            count(f"{SILVER} WHERE price IS NULL OR price <= 0"), 0,
            "silver.orders contains null or non-positive price")

    def test_customer_id_not_null(self):
        self.assertEqual(
            count(f"{SILVER} WHERE customer_id IS NULL"), 0,
            "silver.orders contains null customer_id (orphan order)")

    def test_no_future_purchase_dates(self):
        self.assertEqual(
            count(f"{SILVER} WHERE order_purchase_timestamp > current_timestamp()"), 0,
            "silver.orders contains a future order_purchase_timestamp")

    def test_customer_state_is_uppercase(self):
        self.assertEqual(
            count(f"{SILVER} WHERE customer_state != upper(customer_state)"), 0,
            "silver.orders customer_state is not upper-cased")

    def test_order_status_is_lowercase(self):
        self.assertEqual(
            count(f"{SILVER} WHERE order_status != lower(order_status)"), 0,
            "silver.orders order_status is not lower-cased")

    # --- verify.sql: nothing vanished ---------------------------------------

    def test_row_accounting(self):
        silver = count(SILVER)
        quarantine = count(QUARANTINE)
        source = count(SOURCE)
        self.assertEqual(
            silver + quarantine, source,
            f"silver ({silver}) + quarantine ({quarantine}) != source ({source})")

    # --- quarantine integrity ------------------------------------------------

    def test_every_quarantined_row_has_a_reason(self):
        self.assertEqual(
            count(f"{QUARANTINE} WHERE reject_reason IS NULL OR trim(reject_reason) = ''"), 0,
            "quarantine has rows with no reject_reason")

    def test_reasons_are_from_the_contract(self):
        rows = databricks_sql.run(
            f"SELECT DISTINCT reject_reason FROM {QUARANTINE}")["rows"]
        found = {r[0] for r in rows}
        self.assertTrue(
            found.issubset(EXPECTED_REASONS),
            f"unexpected reject_reason value(s): {found - EXPECTED_REASONS}")

    def test_reason_breakdown_accounts_for_all_quarantined_rows(self):
        breakdown = databricks_sql.run(
            f"SELECT reject_reason, count(*) FROM {QUARANTINE} GROUP BY reject_reason")["rows"]
        summed = sum(int(n) for _, n in breakdown)
        self.assertEqual(summed, count(QUARANTINE),
                         "reject_reason breakdown does not sum to the quarantine row count")

    # --- typing & lineage ----------------------------------------------------

    def test_column_types(self):
        rows = databricks_sql.run(
            "SELECT column_name, full_data_type FROM meetup_demo.information_schema.columns "
            "WHERE table_schema = 'silver' AND table_name = 'orders'")["rows"]
        types = {name: dtype for name, dtype in rows}
        self.assertEqual(types.get("price"), "decimal(10,2)")
        self.assertEqual(types.get("freight_value"), "decimal(10,2)")
        for ts_col in (
            "order_purchase_timestamp", "order_approved_at",
            "order_delivered_customer_date", "order_estimated_delivery_date",
        ):
            self.assertEqual(types.get(ts_col), "timestamp", f"{ts_col} is not TIMESTAMP")

    def test_lineage_columns_present_and_populated(self):
        for table in (SILVER, QUARANTINE):
            self.assertEqual(
                count(f"{table} WHERE _ingested_at IS NULL"), 0,
                f"{table} has null _ingested_at")
            self.assertEqual(
                count(f"{table} WHERE _source_file IS NULL OR trim(_source_file) = ''"), 0,
                f"{table} has empty _source_file")

    # --- deduplication keeps the most recent order (requirement #4) ----------

    def test_retained_row_is_the_most_recent_per_order_id(self):
        """Every order_id in silver must carry the newest order_purchase_timestamp
        seen for that id in the source -- proving recency (not cleanliness) decides
        the dedup winner."""
        stale = int(databricks_sql.scalar(f"""
            SELECT count(*)
            FROM {SILVER} s
            JOIN (
              SELECT order_id, max(CAST(order_purchase_timestamp AS TIMESTAMP)) AS max_opts
              FROM {SOURCE}
              GROUP BY order_id
            ) m ON s.order_id = m.order_id
            WHERE s.order_purchase_timestamp <> m.max_opts"""))
        self.assertEqual(stale, 0, "silver retained an order that is not the most recent for its order_id")

    # --- the contract itself (requirement #1) --------------------------------

    def test_contract_source_is_reported(self):
        """load_orders_contract() must return a non-empty rule set and say where
        it came from. In this workspace the data_contracts table is absent, so it
        resolves to the documented fallback; if the table is ever created this
        test still passes (source == 'table')."""
        rules, source = data_contract.load_orders_contract()
        self.assertIn(source, {"table", "fallback"})
        self.assertTrue(rules, "contract loaded no rules")
        for r in rules:
            self.assertIn(r["on_violation"], data_contract.VALID_DISPOSITIONS)
        if source == "fallback":
            self.assertIs(rules, data_contract.FALLBACK_ORDERS)
            self.assertFalse(
                data_contract.contract_table_present(),
                "fallback used but data_contracts table appears to exist")

    # --- idempotency ---------------------------------------------------------

    def test_pipeline_is_idempotent(self):
        before = (count(SILVER), count(QUARANTINE))
        run_pipeline.main()  # re-run the whole pipeline
        after = (count(SILVER), count(QUARANTINE))
        self.assertEqual(
            before, after,
            f"row counts changed after re-run: silver/quarantine {before} -> {after}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
