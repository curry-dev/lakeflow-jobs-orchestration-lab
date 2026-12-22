# Databricks notebook source
# MAGIC %md
# MAGIC # 03 / Publish summary
# MAGIC I publish only after all region tasks finish successfully.

# COMMAND ----------
for name, default in [('catalog', 'main'), ('schema', 'lakeflow_jobs_lab')]:
    dbutils.widgets.text(name, default)
catalog = dbutils.widgets.get('catalog')
schema = dbutils.widgets.get('schema')
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog}`.`{schema}`.`orders_region_summary` USING DELTA AS
SELECT region, COUNT(*) AS active_orders,
       ROUND(SUM(order_amount), 2) AS active_revenue
FROM `{catalog}`.`{schema}`.`orders_current`
WHERE NOT is_deleted
GROUP BY region""")
print('Published regional summary')
