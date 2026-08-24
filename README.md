# databricks-agent-demo

Bronze-to-silver pipeline on Databricks, built live by three agents from three
different vendors.

Built for a meetup demo. The pipeline code, the review and the documentation in
this repository were produced on stage.

## The agents

| Agent | Vendor | Owns |
|---|---|---|
| [`builder`](agents/builder.yaml) | Claude | Pipeline code and tests |
| [`reviewer`](agents/reviewer.yaml) | Codex | Reviewing the diff against the data contract |
| [`documenter`](agents/documenter.yaml) | Gemini | Flowchart and documentation |

Orchestrated by [Omnigent](https://omnigent.ai). Compare the three YAML files:
only the `harness` and `model` lines differ.

## Credentials

API keys are read from environment variables and referenced as `${VAR}`. No key
is ever written into this repository. A pre-commit hook scans staged changes;
enable it with:

```bash
git config core.hooksPath .githooks
```

## The data

A deliberately dirty parquet file in a Unity Catalog external volume. The quality
rules are **not** in the code — they live in
`meetup_demo.bronze.data_contracts`, and the agents read them.

See [AGENTS.md](AGENTS.md) for the shared context, and
[tasks/silver_orders.md](tasks/silver_orders.md) for the task.

## Layout

```
agents/      three agent definitions
tasks/       the task spec given to the builder
pipelines/   pipeline code       (written on stage)
tests/       tests               (written on stage)
docs/        flowchart and docs  (written on stage)
scripts/     verification SQL
```
