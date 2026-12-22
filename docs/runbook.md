# Operations runbook

## First execution

I upload the sample CSVs to the configured Unity Catalog volume, deploy the bundle in a development workspace, and run the job for `2026-12-01`.

I expect `inspect_batch` to set `ready=true` and row_count=5. The If/else task should take the `true` branch, process `east` and `west`, and finally publish a summary.

## Second execution

I run again with `ingest_date=2026-12-02`. One order amount changes, one order is cancelled, one order is new, and one event is a replay. In the completed table I expect East to contain 2 active orders totaling 103.00 and West to contain 2 active orders totaling 190.00.

## Empty batch scenario

I can create an empty CSV with only a header and run the job using that date. I expect the false branch to execute and the publication step to be skipped. Missing file paths should **fail** rather than silently count as empty.

## Failure recovery

1. Locate the failed task in the Jobs run graph.
2. Check the notebook output and upstream task values.
3. Fix the source or configuration, and repair the run if appropriate.
4. Reconcile unique order keys and active totals after replay.
5. Do not advance an ingestion checkpoint merely because the inspection task succeeded.

## Manual SQL checks

```sql
SELECT region, COUNT(*) AS active_orders, SUM(order_amount) AS active_revenue
FROM main.lakeflow_jobs_lab.orders_current
WHERE NOT is_deleted
GROUP BY region;

SELECT order_id, COUNT(*) AS row_count
FROM main.lakeflow_jobs_lab.orders_current
GROUP BY order_id HAVING COUNT(*) > 1;
```

All expected counts above are derived from the included synthetic files and local Python model, not observed from a live workspace.
