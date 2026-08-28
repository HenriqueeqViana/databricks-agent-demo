#!/usr/bin/env python3
"""Run the bronze->silver orders pipeline against the live warehouse.

The pipeline is contract-driven (see data_contract.py): it loads the quality
rules from meetup_demo.bronze.data_contracts when that table exists, otherwise
from the documented fallback, and honours every on_violation disposition:

    fail  -> checked FIRST; if any row hits a fail-flagged rule the run raises
             and neither target table is (re)written
    drop  -> excluded from both tables (handled inside the generated SQL)
    quarantine / fix -> handled inside the generated SQL

Every statement is CREATE OR REPLACE, so the run is idempotent: re-running
rebuilds the view and both tables from source without duplicating rows.

Usage:
    python pipelines/run_pipeline.py

Connection/auth come from the environment (see databricks_sql.py). No secrets
are read from or written to this repo.
"""
from __future__ import annotations

import sys

import databricks_sql
import data_contract


def split_statements(sql: str) -> list[str]:
    """Split a SQL script into runnable statements.

    The Statement Execution API runs one statement per call. We first strip
    `--` line comments (so a ';' inside a comment can't split a statement),
    then split on ';'. The generated SQL has no ';' inside string literals, so
    this is safe. Empty chunks are dropped.
    """
    stripped = "\n".join(line.split("--", 1)[0] for line in sql.splitlines())
    return [chunk.strip() for chunk in stripped.split(";") if chunk.strip()]


def enforce_fail_rules(rules) -> None:
    """Run every 'fail' rule's check first; raise if any row violates one."""
    sql = data_contract.fail_check_sql(rules)
    if sql is None:
        return
    res = databricks_sql.run(sql)
    if res["rows"]:
        breakdown = ", ".join(f"{rule}={n}" for rule, n in res["rows"])
        raise RuntimeError(
            f"Pipeline aborted: rows violate fail-flagged contract rules ({breakdown}). "
            f"No tables were written.")


def main() -> int:
    rules, source = data_contract.load_orders_contract()
    print(f"Contract source: {source} "
          f"({'live data_contracts table' if source == 'table' else 'documented fallback'})")
    print(f"Rules: {len(rules)} "
          f"(fix={sum(1 for r in rules if r['on_violation'] == 'fix')}, "
          f"quarantine={sum(1 for r in rules if r['on_violation'] == 'quarantine')}, "
          f"drop={sum(1 for r in rules if r['on_violation'] == 'drop')}, "
          f"fail={sum(1 for r in rules if r['on_violation'] == 'fail')})")

    enforce_fail_rules(rules)

    statements = split_statements(data_contract.render_sql(rules))
    print(f"\nRunning {len(statements)} statement(s) against warehouse "
          f"{databricks_sql.DEFAULT_WAREHOUSE} (profile {databricks_sql.DEFAULT_PROFILE})\n")
    for i, stmt in enumerate(statements, 1):
        first_line = next(ln for ln in stmt.splitlines()
                          if ln.strip() and not ln.strip().startswith("--"))
        print(f"[{i}/{len(statements)}] {first_line.strip()[:80]} ...")
        databricks_sql.run(stmt)

    print("\nPipeline complete.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
