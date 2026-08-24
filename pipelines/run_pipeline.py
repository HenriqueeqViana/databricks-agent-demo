#!/usr/bin/env python3
"""Run the bronze->silver orders pipeline against the live warehouse.

Executes pipelines/silver_orders.sql statement-by-statement. Every statement is
CREATE OR REPLACE, so the run is idempotent: re-running rebuilds the view and
both tables from source without duplicating rows.

Usage:
    python pipelines/run_pipeline.py

Connection/auth come from the environment (see databricks_sql.py). No secrets
are read from or written to this repo.
"""
from __future__ import annotations

import os
import sys

import databricks_sql

SQL_FILE = os.path.join(os.path.dirname(__file__), "silver_orders.sql")


def split_statements(sql: str) -> list[str]:
    """Split a SQL script into runnable statements.

    The Statement Execution API runs one statement per call. We first strip
    `--` line comments (so a ';' inside a comment can't split a statement),
    then split on ';'. Our SQL has no ';' inside string literals, so this is
    safe. Empty chunks are dropped.
    """
    stripped = "\n".join(line.split("--", 1)[0] for line in sql.splitlines())
    return [chunk.strip() for chunk in stripped.split(";") if chunk.strip()]


def main() -> int:
    with open(SQL_FILE, "r", encoding="utf-8") as fh:
        script = fh.read()

    statements = split_statements(script)
    print(f"Running {len(statements)} statement(s) against warehouse "
          f"{databricks_sql.DEFAULT_WAREHOUSE} (profile {databricks_sql.DEFAULT_PROFILE})\n")

    for i, stmt in enumerate(statements, 1):
        first_line = next(ln for ln in stmt.splitlines() if ln.strip() and not ln.strip().startswith("--"))
        print(f"[{i}/{len(statements)}] {first_line.strip()[:80]} ...")
        databricks_sql.run(stmt)

    print("\nPipeline complete.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
