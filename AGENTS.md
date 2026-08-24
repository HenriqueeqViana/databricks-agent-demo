# Shared context

Read this before doing anything. It applies to every agent in this repo.

## What this project is

A bronze-to-silver pipeline on Databricks, built live by three agents from three
different vendors, as a demonstration of cross-vendor orchestration.

## The data

Source: a parquet file in a Unity Catalog external volume.

```
/Volumes/meetup_demo/bronze/landing/orders/orders.parquet
```

5,030 rows, 14 columns, e-commerce orders. It is deliberately dirty.

**Do not guess the quality rules.** They are declared in a table:

```sql
SELECT * FROM meetup_demo.bronze.data_contracts WHERE dataset = 'orders';
```

Read that table and apply exactly what it says. Inventing a rule that is not in
the contract is a review failure, not a nice extra.

Governance metadata worth reading:

```sql
DESCRIBE VOLUME EXTENDED meetup_demo.bronze.landing;

SELECT _object_metadata.etag, _object_metadata.content_type
FROM parquet.`/Volumes/meetup_demo/bronze/landing/orders` LIMIT 1;
```

## The target

`meetup_demo.silver.orders` — clean, typed, deduplicated.
`meetup_demo.silver.orders_quarantine` — rejected rows plus a reason column.
Nothing is silently dropped unless the contract says `drop`.

## Rules for every agent

1. **No credentials in code.** Keys come from environment variables and are
   never written to a file. If you find yourself typing a token, key, password
   or connection string into the repo, stop.
2. **No secrets in commit messages or PR descriptions either.**
3. Read before writing. Check whether documentation, tests or pipeline code
   already exist before creating new ones.
4. Small commits, clear messages. This repo is read by an audience.
5. Do not force-push. Do not rewrite history.

## Who does what

| Agent | Vendor | Owns |
|---|---|---|
| `builder` | Claude | Pipeline code and tests |
| `reviewer` | Codex | Reviewing the diff against the contract |
| `documenter` | Gemini | Flowchart and documentation |

Stay in your lane. If you spot a problem outside it, report it — don't fix it.
