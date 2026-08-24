# Task — bronze to silver: orders

## Source

`/Volumes/meetup_demo/bronze/landing/orders/orders.parquet` — 5,030 rows.

## Target

| Table | Contents |
|---|---|
| `meetup_demo.silver.orders` | clean, typed, deduplicated |
| `meetup_demo.silver.orders_quarantine` | rejected rows + `reject_reason` |

## Requirements

1. Read the expectations from `meetup_demo.bronze.data_contracts`
   (`dataset = 'orders'`). Do not hardcode a rule that is not in that table.
2. Honour the `on_violation` column: `drop`, `quarantine`, `fail`, `fix`.
3. Cast the timestamp columns from string to TIMESTAMP; cast `price` and
   `freight_value` to DECIMAL(10,2).
4. Deduplicate on `order_id`, keeping the most recent
   `order_purchase_timestamp`.
5. Add `_ingested_at` and `_source_file` to every row.
6. Idempotent: running twice must not duplicate rows.
7. Tests in `tests/` asserting each expectation holds on the output.

## Definition of done

`scripts/verify.sql` returns zeroes across the board, and every rejected row is
present in the quarantine table with a reason.
