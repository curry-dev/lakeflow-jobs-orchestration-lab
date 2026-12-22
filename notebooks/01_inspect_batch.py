# Databricks notebook source
# MAGIC %md
# MAGIC # 01 / Inspect batch
# MAGIC I inspect the landing file and decide if downstream regional processing is necessary.

# COMMAND ----------
from pyspark.sql import functions as F

for name, default in [('ingest_date', '2026-12-01'), ('catalog', 'main'), ('schema', 'lakeflow_jobs_lab'), ('volume', 'landing')]:
    dbutils.widgets.text(name, default)

params = {name: dbutils.widgets.get(name) for name in ['ingest_date', 'catalog', 'schema', 'volume']}
assert len(params['ingest_date']) == 10 and params['ingest_date'][4] == '-', 'Expected YYYY-MM-DD ingest_date'
filename = 'orders_batch_' + params['ingest_date'].replace('-', '_') + '.csv'
source = f"/Volumes/{params['catalog']}/{params['schema']}/{params['volume']}/{filename}"

schema = 'event_id STRING, order_id STRING, region STRING, event_ts TIMESTAMP, customer_id STRING, order_amount DECIMAL(12,2), order_status STRING'
df = spark.read.option('header', True).schema(schema).csv(source)
count = df.count()
invalid = df.filter('event_id IS NULL OR order_id IS NULL OR region IS NULL OR event_ts IS NULL').count()
if invalid:
    raise ValueError(f'Found {invalid} invalid events in {source}')

print({'path': source, 'row_count': count, 'invalid_rows': invalid})
dbutils.jobs.taskValues.set(key='ready', value='true' if count > 0 else 'false')
dbutils.jobs.taskValues.set(key='row_count', value=count)
