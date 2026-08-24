"""Thin helper to run SQL against a Databricks SQL warehouse.

Auth and connection details come exclusively from the environment; no
credential is ever read from or written to a file in this repo:

  * DATABRICKS_CONFIG_FILE   - points the Databricks CLI at the auth profile
                               (already exported in the demo environment).
  * DATABRICKS_PROFILE       - CLI profile name          (default: henrique-personal)
  * DATABRICKS_WAREHOUSE_ID  - SQL warehouse to run on    (default: serverless starter)

We shell out to the authenticated `databricks` CLI (Statement Execution API)
rather than embedding a token, so secrets stay in the CLI's config file.
"""
from __future__ import annotations

import json
import os
import subprocess
import time

DEFAULT_PROFILE = os.environ.get("DATABRICKS_PROFILE", "henrique-personal")
DEFAULT_WAREHOUSE = os.environ.get("DATABRICKS_WAREHOUSE_ID", "e3d5275dbd14c9a7")

_TERMINAL = {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}


class SqlError(RuntimeError):
    """Raised when a statement does not reach SUCCEEDED."""


def _cli(args: list[str], payload: dict | None = None) -> dict:
    cmd = ["databricks", *args, "-p", DEFAULT_PROFILE]
    if payload is not None:
        cmd += ["--json", json.dumps(payload)]
    out = subprocess.run(cmd, capture_output=True, text=True)
    if out.returncode != 0:
        raise SqlError(f"databricks CLI failed: {out.stderr.strip() or out.stdout.strip()}")
    return json.loads(out.stdout)


def run(statement: str, warehouse_id: str = DEFAULT_WAREHOUSE) -> dict:
    """Execute one SQL statement, polling until it reaches a terminal state.

    Returns {"columns": [str], "rows": [[str, ...]]}. Raises SqlError on failure.
    """
    resp = _cli(
        ["api", "post", "/api/2.0/sql/statements"],
        {
            "warehouse_id": warehouse_id,
            "statement": statement,
            "wait_timeout": "50s",
            "disposition": "INLINE",
            "format": "JSON_ARRAY",
        },
    )

    state = resp["status"]["state"]
    stmt_id = resp["statement_id"]
    while state not in _TERMINAL:
        time.sleep(2)
        resp = _cli(["api", "get", f"/api/2.0/sql/statements/{stmt_id}"])
        state = resp["status"]["state"]

    if state != "SUCCEEDED":
        err = resp["status"].get("error", {}).get("message", "unknown error")
        raise SqlError(f"statement {state}: {err}")

    columns = [c["name"] for c in resp.get("manifest", {}).get("schema", {}).get("columns", [])]
    rows = resp.get("result", {}).get("data_array", []) or []
    return {"columns": columns, "rows": rows}


def scalar(statement: str, warehouse_id: str = DEFAULT_WAREHOUSE):
    """Convenience for a single-cell result (returns the raw string, or None)."""
    rows = run(statement, warehouse_id)["rows"]
    return rows[0][0] if rows and rows[0] else None
