# Lakeflow Jobs | Orchestration Lab

**Databricks · Lakeflow Jobs · PySpark · Delta Lake · Workflows**

I designed this project to explore how I would orchestrate a small, parameterized retail-order pipeline entirely within **Databricks Lakeflow Jobs**. Instead of writing one notebook that does everything, I separated inspection, conditional execution, regional processing, and reporting into distinct tasks. The interesting part here is the **job DAG and its operational behavior**, not a complex transformation.

> **Project status:** I prepared the runnable notebooks, sample files, declarative job configuration, and local tests. I have **not deployed or run this job in an Azure Databricks workspace**. The local Python reference model and repository checks are separate from Spark validation; cloud task execution, permissions, Unity Catalog storage, and alerts still need verification.

![Lakeflow Jobs orchestration diagram](assets/architecture.svg)

## Why I designed it this way

I wanted a workflow where an empty batch does not trigger expensive processing and where separate sales regions can run concurrently. I used an inspection task to compute record counts and set a Databricks task value. An **If/else task** then decides whether to process the batch or record that it was skipped. The **For each task** fan-outs regional processing, and a publication task runs only when that processing succeeds.

The project uses **synthetic order changes**: a replay, a new order, a corrected amount, and a cancellation. I treat `order_id` as the business key and `event_ts` plus `event_id` as the ordering contract. This means rerunning the same batch should not create duplicates or let older events overwrite newer ones.

## Architecture

```mermaid
flowchart LR
    A[CSV events in Unity Catalog volume] --> B[Inspect batch]
    B --> C{Has events?}
    C -->|yes| D[For each region]
    D --> E[MERGE into Delta orders]
    E --> F[Publish regional summary]
    C -->|no| G[Skip and log]
```

| Task | File | Why it exists |
| :--- | :--- | :--- |
| Inspect batch | `notebooks/01_inspect_batch.py` | Validates batch data and shares `ready` using `dbutils.jobs.taskValues`. |
| Gate | `resources/lakeflow_jobs.yml` | Uses task-value-driven If/else control flow. |
| Process each region | `notebooks/02_process_region.py` | Performs idempotent Delta MERGE, keyed by `order_id`. |
| Publish | `notebooks/03_publish_summary.py` | Writes a serving summary after regional tasks complete. |
| Skip | `notebooks/04_skip_empty.py` | Records empty-batch executions without publishing. |

## Repository layout

```text
.
├── assets/architecture.svg
├── data/orders_batch_2026_12_01.csv
├── data/orders_batch_2026_12_02.csv
├── docs/decisions.md
├── docs/runbook.md
├── docs/verification.md
├── notebooks/
│   ├── 01_inspect_batch.py
│   ├── 02_process_region.py
│   ├── 03_publish_summary.py
│   └── 04_skip_empty.py
├── resources/lakeflow_jobs.yml
├── src/orchestration_model.py
├── tests/test_orchestration_model.py
├── databricks.yml
└── README.md
```

## Getting started

1. Create a Databricks catalog and schema where I have permission to create tables (the sample assumes `main.lakeflow_jobs_lab`).
2. Create an external or managed **Unity Catalog volume** to store the synthetic CSV files; upload the two files from `data/`.
3. Install the Databricks CLI and authenticate to the appropriate workspace.
4. In `databricks.yml`, replace example workspace URLs and volume/catalog/schema variables with my own values.
5. Run the bundle commands below from the repository root:

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev retail_order_orchestration --params ingest_date=2026-12-01
```

The volume path used by the notebooks is constructed as `/Volumes/<catalog>/<schema>/<volume>/orders_batch_<ingest_date_with_underscores>.csv`. I upload each batch under that exact filename. I run the next day with `--params ingest_date=2026-12-02`.

**Important:** The bundle is a **deployment template**, not a record of a successful deployment. The task definitions and bundle syntax should be validated against my workspace's Databricks CLI/runtime version before being treated as production configuration.

## How I handle reruns

I order incoming records per `order_id` by descending `event_ts` and `event_id`. My Spark MERGE compares that event ordering to the last applied event on the target. A replay is therefore a no-op, and an older correction cannot roll back a newer status. A cancellation remains in the table as a soft-deleted record, which makes the history easier to audit.

The job is **not** a transactional multi-task workflow: regional MERGEs can succeed while a later task fails. In that case I would repair the failed run or rerun the batch; the idempotent MERGE makes this safer, but I would still reconcile counts and status totals before publishing.

## Local check

The `src/` model is intentionally standard-library Python. It lets me test event ordering, input validation, soft deletes and rerun safety without claiming to have executed Spark.

```bash
python -m unittest discover -s tests -v
python -m compileall -q src notebooks
```

## What's demonstrated vs. planned

| Capability | Status |
| :--- | :--- |
| Workflow DAG, four notebook task files and job bundle template | Included |
| Synthetic two-region order events and local reconciliation | Included |
| Local reference-model tests | Run and passing |
| Real workspace job execution, secret/auth setup | Not performed |
| Workspace notification destinations, production alert routing | Documented as follow-up |
| Scheduled trigger and production release pipeline | Intentionally not enabled |

## Further reading and learning reference

I used Ansh Lamba's [Lakeflow Jobs course](https://youtu.be/uNOQTmyeh3k) as a topic guide and built this separate synthetic-order lab around it. The examples and documentation in this repository are my own practice materials; I have not copied the instructor's project source.

I also checked the [Databricks Lakeflow Jobs](https://learn.microsoft.com/en-us/azure/databricks/jobs/) and [control flow](https://learn.microsoft.com/en-us/azure/databricks/jobs/control-flow) documentation for task orchestration concepts.
