# Databricks notebook source
# MAGIC %md
# MAGIC # 04 / Skip empty batch
# MAGIC I make empty executions observable without writing a misleading summary.

# COMMAND ----------
dbutils.widgets.text('ingest_date', '2026-12-01')
print({'outcome': 'skipped', 'reason': 'empty_batch', 'ingest_date': dbutils.widgets.get('ingest_date')})
