# Databricks notebook source
# MAGIC %md
# MAGIC # 02 / Process one region
# MAGIC I rank events per business key and merge only fresher changes into the Delta table.

# COMMAND ----------
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

for name, default in [('region', 'east'), ('ingest_date', '2026-12-01'), ('catalog', 'main'), ('schema', 'lakeflow_jobs_lab'), ('volume', 'landing')]:
    dbutils.widgets.text(name, default)
region, ingest_date = dbutils.widgets.get('region'), dbutils.widgets.get('ingest_date')
catalog, schema, volume = [dbutils.widgets.get(k) for k in ['catalog', 'schema', 'volume']]
assert region in ('east', 'west'), 'Unknown region'
filename = 'orders_batch_' + ingest_date.replace('-', '_') + '.csv'
path = f'/Volumes/{catalog}/{schema}/{volume}/{filename}'
full_table = f'`{catalog}`.`{schema}`.`orders_current`'
spark.sql(f'CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`')
schema_csv = 'event_id STRING, order_id STRING, region STRING, event_ts TIMESTAMP, customer_id STRING, order_amount DECIMAL(12,2), order_status STRING'
incoming = spark.read.option('header', True).schema(schema_csv).csv(path).filter(F.col('region') == region)

# COMMAND ----------
window = Window.partitionBy('order_id').orderBy(F.col('event_ts').desc(), F.col('event_id').desc())
changes = (incoming.withColumn('rn', F.row_number().over(window)).filter('rn = 1').drop('rn')
           .withColumn('is_deleted', F.col('order_status') == F.lit('CANCELLED')))
# DDL is idempotent and establishes an explicit target schema.
spark.sql(f"""CREATE TABLE IF NOT EXISTS {full_table} (
  event_id STRING, order_id STRING, region STRING, event_ts TIMESTAMP,
  customer_id STRING, order_amount DECIMAL(12,2), order_status STRING, is_deleted BOOLEAN
) USING DELTA""")

# COMMAND ----------
# I use an event-time guard for safe replays and out-of-order arrival.
# Regions may execute in parallel; order_id must be unique across regions.
(delta := DeltaTable.forName(spark, full_table))
(delta.alias('t').merge(changes.alias('s'), 't.order_id = s.order_id')
 .whenMatchedUpdateAll(condition='s.event_ts > t.event_ts OR (s.event_ts = t.event_ts AND s.event_id > t.event_id)')
 .whenNotMatchedInsertAll().execute())
print({'region': region, 'events_read': incoming.count(), 'business_keys': changes.count()})
