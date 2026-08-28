"""The data contract for the `orders` dataset, and the SQL it generates.

Requirement #1/#2 of tasks/silver_orders.md say to read the quality rules from
`meetup_demo.bronze.data_contracts` (dataset = 'orders') and honour each rule's
`on_violation` disposition. This module implements that machinery generically:
given a list of rules with per-rule `on_violation`, it renders the bronze->silver
transform SQL, honouring all four dispositions:

    drop        -> row is silently excluded from BOTH target tables
    quarantine  -> row goes to orders_quarantine with its reject_reason
    fail        -> the pipeline run raises if ANY row hits the rule
    fix         -> the column is corrected in place and the row is kept

`load_orders_contract()` reads the rules from the live table when it exists.

--------------------------------------------------------------------------------
ENVIRONMENT BLOCKER (verified 2026-08-25)
--------------------------------------------------------------------------------
`meetup_demo.bronze.data_contracts` does NOT exist in this workspace. This was
confirmed rigorously, not merely via an information_schema name search:

  * current_user() = henriquevianaeq@gmail.com = OWNER of meetup_demo.bronze
    (information_schema.schemata.schema_owner), so access is not the barrier;
    the same principal can read system.access.audit.
  * DESCRIBE TABLE meetup_demo.bronze.data_contracts  ->  TABLE_OR_VIEW_NOT_FOUND
    (SQLSTATE 42P01). That is the not-found shape, NOT a permission-denied shape
    (which would be INSUFFICIENT_PERMISSIONS / 42501).
  * information_schema.tables lists exactly one table in bronze: `orders`.
  * A sweep of every accessible catalog (meetup_demo, workspace, samples, system)
    for %contract% / %expectation% / %data_qual% returned nothing.

Because the table is genuinely absent, requirement #1/#2 cannot be satisfied from
its declared source. The rules below are a FALLBACK inferred strictly from
scripts/verify.sql (the definition of done) and nothing beyond it. This fallback
approach was used in an earlier round pending explicit human sign-off on the
specific implementation -- it is not a claim that requirement #1 is met from its
declared source. If the table is ever created, `load_orders_contract()` reads it
instead of this fallback, with no code change.
"""
from __future__ import annotations

from typing import Optional

import databricks_sql

# The real source. NOTE: tasks/silver_orders.md and scripts/verify.sql spell the
# path as .../landing/orders/orders.parquet, but the actual Unity Catalog volume
# holds a single FILE at .../landing/orders.parquet (verified with LIST; the
# directory form .../landing/orders returns PATH_NOT_FOUND). We use the path that
# actually resolves.
REAL_SOURCE = "parquet.`/Volumes/meetup_demo/bronze/landing/orders.parquet`"

CONTRACT_TABLE = "meetup_demo.bronze.data_contracts"
DATASET = "orders"

# Ordered source columns and the base expression used to type each one. Fix rules
# (below) override the expression for the column they target.
BASE_COLUMNS: list[tuple[str, str]] = [
    ("order_id", "order_id"),
    ("customer_id", "customer_id"),
    ("order_status", "order_status"),
    ("order_purchase_timestamp", "CAST(order_purchase_timestamp AS TIMESTAMP)"),
    ("order_approved_at", "CAST(order_approved_at AS TIMESTAMP)"),
    ("order_delivered_customer_date", "CAST(order_delivered_customer_date AS TIMESTAMP)"),
    ("order_estimated_delivery_date", "CAST(order_estimated_delivery_date AS TIMESTAMP)"),
    ("payment_type", "payment_type"),
    ("payment_installments", "payment_installments"),
    ("price", "CAST(price AS DECIMAL(10,2))"),
    ("freight_value", "CAST(freight_value AS DECIMAL(10,2))"),
    ("product_category", "product_category"),
    ("customer_state", "customer_state"),
    ("seller_state", "seller_state"),
]

OUTPUT_COLUMNS = [name for name, _ in BASE_COLUMNS]

# Dedup key (requirement #4): keep the row with the MOST RECENT
# order_purchase_timestamp, full stop. Recency is the primary key; the remaining
# keys are deterministic tie-breakers only (so a re-run is stable) and never
# depend on whether a row is "clean".
DEDUP_ORDER_BY = [
    "order_purchase_timestamp DESC NULLS LAST",
    "order_approved_at DESC NULLS LAST",
    "price DESC NULLS LAST",
    "freight_value DESC NULLS LAST",
    "customer_id DESC NULLS LAST",
]


class Rule(dict):
    """One data-contract rule.

    Expectation rules (on_violation in drop/quarantine/fail):
        {name, column, on_violation, violation_expr}   # violation_expr TRUE == bad
    Fix rules (on_violation == 'fix'):
        {name, column, on_violation: 'fix', fix_expr}   # replacement value for column
    """

    @property
    def on_violation(self) -> str:
        return self["on_violation"]


VALID_DISPOSITIONS = {"drop", "quarantine", "fail", "fix"}

# Fallback contract, inferred strictly from scripts/verify.sql. Order matters:
# expectation rules are evaluated top-to-bottom for reject_reason priority.
FALLBACK_ORDERS: list[Rule] = [
    # --- fix rules (applied in place, row kept) ---
    Rule(name="order_status_lowercase", column="order_status",
         on_violation="fix", fix_expr="lower(order_status)"),
    Rule(name="customer_state_uppercase", column="customer_state",
         on_violation="fix", fix_expr="upper(customer_state)"),
    # --- expectation rules (violation_expr TRUE == row violates) ---
    Rule(name="customer_id_null", column="customer_id",
         on_violation="quarantine", violation_expr="customer_id IS NULL"),
    Rule(name="price_null_or_nonpositive", column="price",
         on_violation="quarantine", violation_expr="price IS NULL OR price <= 0"),
    Rule(name="future_purchase_timestamp", column="order_purchase_timestamp",
         on_violation="quarantine",
         violation_expr="order_purchase_timestamp > current_timestamp()"),
]


# --------------------------------------------------------------------------- #
# Loading the contract (live table if present, else the documented fallback)
# --------------------------------------------------------------------------- #

def contract_table_present() -> bool:
    """True iff the data_contracts table exists and is describable.

    Distinguishes a genuine not-found from other errors: only TABLE_OR_VIEW_NOT_FOUND
    means absent; any other SqlError (e.g. a real permission error) is re-raised so
    we never mistake it for absence.
    """
    try:
        databricks_sql.run(f"DESCRIBE TABLE {CONTRACT_TABLE}")
        return True
    except databricks_sql.SqlError as exc:
        if "TABLE_OR_VIEW_NOT_FOUND" in str(exc):
            return False
        raise


def _rules_from_table() -> list[Rule]:
    """Map rows of the live data_contracts table into Rule objects.

    Expects, at minimum, columns describing each rule's target column, its
    boolean violation expression (or fix expression) and its on_violation value.
    If the live schema does not carry a recognisable violation/fix expression we
    raise rather than guess -- inventing a mapping would repeat the very mistake
    the contract forbids.
    """
    res = databricks_sql.run(
        f"SELECT * FROM {CONTRACT_TABLE} WHERE dataset = '{DATASET}'")
    cols = [c.lower() for c in res["columns"]]

    if not res["rows"]:
        raise ValueError(
            f"{CONTRACT_TABLE} has no rows for dataset = {DATASET!r}. An empty "
            f"contract for a dataset that is supposed to have one is almost "
            f"certainly a mistake; refusing to run with zero rules.")

    def pick(row, *candidates):
        for cand in candidates:
            if cand in cols:
                return row[cols.index(cand)]
        return None

    def blank(value) -> bool:
        return value is None or str(value).strip() == ""

    rules: list[Rule] = []
    for i, row in enumerate(res["rows"]):
        where = f"{CONTRACT_TABLE} row {i} (dataset={DATASET!r})"
        on_violation = (pick(row, "on_violation", "action") or "").strip().lower()
        if on_violation not in VALID_DISPOSITIONS:
            raise ValueError(
                f"{where} has unknown on_violation {on_violation!r}; "
                f"expected one of {sorted(VALID_DISPOSITIONS)}")
        name = pick(row, "name", "rule_name", "rule", "expectation")
        if blank(name):
            raise ValueError(f"{where} is missing a rule name")
        column = pick(row, "column_name", "column", "field")
        if blank(column):
            raise ValueError(f"rule {name!r} in {where} is missing a target column")
        expr = pick(row, "violation_expr", "expression", "check", "constraint", "predicate")
        fix_expr = pick(row, "fix_expr", "fix_expression", "correction")
        if on_violation == "fix":
            if blank(fix_expr):
                raise ValueError(f"fix rule {name!r} in {where} has no fix expression")
            rules.append(Rule(name=name, column=column, on_violation="fix", fix_expr=fix_expr))
        else:
            if blank(expr):
                raise ValueError(
                    f"rule {name!r} in {where} has no violation expression; "
                    f"refusing to guess one")
            rules.append(Rule(name=name, column=column, on_violation=on_violation,
                              violation_expr=expr))
    return rules


def load_orders_contract() -> tuple[list[Rule], str]:
    """Return (rules, source) where source is 'table' or 'fallback'.

    Reads the live data_contracts table when it exists; otherwise returns the
    documented fallback (see module docstring for why the table is absent).
    """
    if contract_table_present():
        return _rules_from_table(), "table"
    return FALLBACK_ORDERS, "fallback"


# --------------------------------------------------------------------------- #
# SQL generation (honours every on_violation disposition)
# --------------------------------------------------------------------------- #

COLUMN_NAMES = {name for name, _ in BASE_COLUMNS}


def _sql_str(value: str) -> str:
    """Return `value` as a safe SQL string literal (single quotes doubled).

    Rule names are contract-supplied and end up inside SQL string literals
    (reject_reason labels, fail-check tags); a stray apostrophe would otherwise
    break or inject into the generated SQL.
    """
    return "'" + str(value).replace("'", "''") + "'"


def validate_rules(rules: list[Rule]) -> None:
    """Validate every rule before any SQL is generated.

    Guarantees a malformed rule can never silently vanish from the output,
    regardless of where it came from (table-loaded, fallback, or hand-built):

      * on_violation must be one of VALID_DISPOSITIONS -- otherwise the rule
        would match no disposition bucket and disappear from the SQL;
      * a rule's target column, when present, must be a real source column --
        _fix_map() only checked this for 'fix' rules, so a quarantine/drop/fail
        rule on a bogus column previously went unvalidated.

    render_sql() and fail_check_sql() both call this first.
    """
    for r in rules:
        on_violation = r.get("on_violation")
        if on_violation not in VALID_DISPOSITIONS:
            raise ValueError(
                f"rule {r.get('name')!r} has unknown on_violation {on_violation!r}; "
                f"expected one of {sorted(VALID_DISPOSITIONS)}")
        column = r.get("column")
        if on_violation == "fix" and column is None:
            raise ValueError(f"fix rule {r.get('name')!r} has no target column")
        if column is not None and column not in COLUMN_NAMES:
            raise ValueError(
                f"rule {r.get('name')!r} targets unknown column {column!r}; "
                f"expected one of {sorted(COLUMN_NAMES)}")


def _fix_map(rules: list[Rule]) -> dict[str, str]:
    fixes: dict[str, str] = {}
    for r in rules:
        if r["on_violation"] != "fix":
            continue
        column = r.get("column")
        if column not in COLUMN_NAMES:
            raise ValueError(
                f"fix rule {r.get('name')!r} targets unknown column {column!r}; "
                f"expected one of {sorted(COLUMN_NAMES)}")
        if column in fixes:
            raise ValueError(
                f"multiple fix rules target column {column!r}; "
                f"at most one fix per column is allowed")
        fixes[column] = r["fix_expr"]
    return fixes


def _expectations(rules: list[Rule], disposition: str) -> list[Rule]:
    return [r for r in rules if r["on_violation"] == disposition]


def _typed_cte(rules: list[Rule], source: str, indent: str = "    ") -> str:
    """The `typed` CTE: cast columns and apply fix rules in place."""
    fixes = _fix_map(rules)
    lines = []
    for name, base_expr in BASE_COLUMNS:
        expr = fixes.get(name, base_expr)
        suffix = "  -- fix" if name in fixes else ""
        lines.append(f"{indent}{expr} AS {name},{suffix}" if suffix
                     else f"{indent}{expr} AS {name},")
    lines.append(f"{indent}_metadata.file_path AS _source_file")
    return (
        "typed AS (\n"
        f"  SELECT\n{chr(10).join(lines)}\n"
        f"  FROM {source}\n"
        ")"
    )


def _reason_case(rules: list[Rule], indent: str = "      ") -> str:
    quarantine = _expectations(rules, "quarantine")
    if not quarantine:
        return "CAST(NULL AS STRING)"
    whens = "\n".join(
        f"{indent}WHEN {r['violation_expr']} THEN {_sql_str(r['name'])}" for r in quarantine)
    return f"CASE\n{whens}\n{indent}ELSE NULL\n{indent[:-2]}END"


def _dropped_expr(rules: list[Rule]) -> str:
    drops = _expectations(rules, "drop")
    if not drops:
        return "FALSE"
    return " OR ".join(f"({r['violation_expr']})" for r in drops)


def render_sql(
    rules: list[Rule],
    source: str = REAL_SOURCE,
    view: str = "meetup_demo.silver._orders_transformed",
    silver: str = "meetup_demo.silver.orders",
    quarantine: str = "meetup_demo.silver.orders_quarantine",
) -> str:
    """Render the full bronze->silver script for a given contract."""
    validate_rules(rules)
    out_cols = ",\n  ".join(OUTPUT_COLUMNS)
    order_by = ",\n        ".join(DEDUP_ORDER_BY)

    header = f"""-- =============================================================================
-- Bronze -> Silver : orders   (GENERATED by pipelines/data_contract.py)
-- =============================================================================
-- Do not edit by hand. Regenerate with:  python pipelines/data_contract.py
--
-- Source : {source}
-- Targets: {silver}            (clean, typed, deduplicated)
--          {quarantine} (rejected rows + reject_reason)
--
-- Rules come from a data contract and each row's on_violation is honoured:
--   drop -> excluded from both tables | quarantine -> kept with reject_reason
--   fail -> pipeline run raises        | fix -> corrected in place, row kept
-- (fail rules are enforced by pipelines/run_pipeline.py before the tables are
--  written; see that file.)
-- Dedup (requirement #4): keep the row with the most-recent
-- order_purchase_timestamp -- recency is the sole ranking key.
-- Idempotent: every statement is CREATE OR REPLACE.
-- ============================================================================="""

    schema_stmt = "CREATE SCHEMA IF NOT EXISTS meetup_demo.silver"

    view_stmt = f"""CREATE OR REPLACE VIEW {view} AS
WITH {_typed_cte(rules, source)},
flagged AS (
  SELECT
    *,
    {_reason_case(rules)} AS _rule_reject_reason,
    {_dropped_expr(rules)} AS _is_dropped
  FROM typed
),
kept AS (
  -- 'drop' rows leave here: excluded from both tables and from dedup ranking.
  SELECT * FROM flagged WHERE NOT _is_dropped
),
ranked AS (
  SELECT
    *,
    row_number() OVER (
      PARTITION BY order_id
      ORDER BY {order_by}
    ) AS _rn
  FROM kept
)
SELECT
  {out_cols},
  current_timestamp() AS _ingested_at,
  _source_file,
  CASE
    WHEN _rule_reject_reason IS NOT NULL THEN _rule_reject_reason
    WHEN _rn > 1 THEN 'duplicate_order_id'
    ELSE NULL
  END AS reject_reason
FROM ranked"""

    silver_stmt = f"""CREATE OR REPLACE TABLE {silver} AS
SELECT
  {out_cols},
  _ingested_at,
  _source_file
FROM {view}
WHERE reject_reason IS NULL"""

    quarantine_stmt = f"""CREATE OR REPLACE TABLE {quarantine} AS
SELECT
  {out_cols},
  _ingested_at,
  _source_file,
  reject_reason
FROM {view}
WHERE reject_reason IS NOT NULL"""

    return (
        header
        + "\n\n" + schema_stmt + ";\n\n"
        + view_stmt + ";\n\n"
        + silver_stmt + ";\n\n"
        + quarantine_stmt + ";\n"
    )


def fail_check_sql(rules: list[Rule], source: str = REAL_SOURCE) -> Optional[str]:
    """SQL that returns (rule, n) for every 'fail' rule with n>0, or None.

    run_pipeline.py runs this BEFORE writing the tables and raises if any row is
    returned, so a fail-flagged violation aborts the run.
    """
    validate_rules(rules)
    fails = _expectations(rules, "fail")
    if not fails:
        return None
    selects = "\n  UNION ALL\n  ".join(
        f"SELECT {_sql_str(r['name'])} AS rule, count(*) AS n FROM typed WHERE {r['violation_expr']}"
        for r in fails)
    return f"WITH {_typed_cte(rules, source)}\nSELECT rule, n FROM (\n  {selects}\n) WHERE n > 0"


if __name__ == "__main__":
    # Regenerate pipelines/silver_orders.sql from the fallback contract.
    print(render_sql(FALLBACK_ORDERS), end="")
