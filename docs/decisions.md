# Design decisions

## Why I use a control-flow task instead of notebook branching

I keep decisions visible in the Jobs DAG. A task-value gate lets me skip expensive regional work when there is no data. It also makes the decision auditable in the run graph.

## Why I use For each

I can add more regions without rewriting task dependencies, but I limit concurrency to avoid excessive writes. I assume **one order_id belongs to one region**; if that contract changes, I need a partition-safe or serial MERGE strategy.

## Why I publish last

I do not want a partial Gold summary if one region fails. The publication task depends on successful completion of the full regional loop. This does not make all tasks atomic; reruns and reconciliation are still required.

## Why I avoid scheduling the example

A demo should not launch recurring cloud compute by accident. I first test manually, configure notifications, and establish a runtime budget. Once validated, I could add a schedule or file-arrival trigger.

## Production extensions I would add

- Separate dev/test/prod catalogs and workspace configuration.
- Audit events with run ID, source count, target count and reconciliation status.
- Failure notifications and named ownership; no email or webhook addresses checked in.
- Per-task timeouts, bounded retries and a cost-conscious compute choice.
- Automated bundle deployment and drift monitoring.
- Data-quality checks for consistent order IDs across regions and payload changes.
