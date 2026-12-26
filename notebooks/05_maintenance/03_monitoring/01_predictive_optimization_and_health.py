# Databricks notebook source
# MAGIC %md
# MAGIC # Predictive optimization and table health
# MAGIC **Goal:** let the platform do the maintenance, and check that it really does.
# MAGIC
# MAGIC **You will learn**
# MAGIC - What predictive optimization runs, and how to switch it on
# MAGIC - Where to see its work and its cost
# MAGIC - A small health check for all your Iceberg tables

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. What it does
# MAGIC **Concept.** Predictive optimization decides per table whether maintenance pays off, and runs it on serverless compute:
# MAGIC
# MAGIC - `OPTIMIZE`, for compaction and clustering
# MAGIC - `VACUUM`, for old files
# MAGIC - `ANALYZE`, for statistics
# MAGIC
# MAGIC It also works for tables that **external engines** write through the REST catalog. This matters, because those engines are not allowed to run maintenance themselves.
# MAGIC
# MAGIC The setting is inherited: account, catalog, schema, table. New accounts have it on by default.
# MAGIC
# MAGIC **What the code does.** It shows the setting for this schema and for one table. Look for the line about predictive optimization.

# COMMAND ----------

fresh("health_good", "health_small_files")
for table in ("health_good", "health_small_files"):
    spark.sql(f"""CREATE TABLE {table} (id BIGINT, payload STRING) USING ICEBERG CLUSTER BY (id)
                  TBLPROPERTIES ('format-version' = '3', 'iceberg.autoOptimize.autoCompact' = 'false')""")
display(spark.sql(f"DESCRIBE SCHEMA EXTENDED `{CATALOG}`.`{SCHEMA}`"))
display(spark.sql("DESCRIBE TABLE EXTENDED health_good").where("lower(col_name) LIKE '%predictive%'"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Switch it on
# MAGIC **Concept.** You need the right permission on the object. `INHERIT` goes back to the setting of the parent. The statement is only printed here, because it changes a setting that has a cost.

# COMMAND ----------

print(f"ALTER SCHEMA `{CATALOG}`.`{SCHEMA}` ENABLE PREDICTIVE OPTIMIZATION;")
print(f"ALTER TABLE `{CATALOG}`.`{SCHEMA}`.health_good INHERIT PREDICTIVE OPTIMIZATION;")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. See what it did, and what it cost
# MAGIC **Concept.** The system table `system.storage.predictive_optimization_operations_history` has one row per operation. You need access to the `system` catalog. An empty result for new tables is normal, because the service looks at a table only after some activity.

# COMMAND ----------

try_feature("SELECT on system.storage", lambda: display(spark.sql(f"""
    SELECT table_name, operation_type, operation_status, count(DISTINCT operation_id) AS operations, sum(usage_quantity) AS estimated_dbu
    FROM system.storage.predictive_optimization_operations_history
    WHERE catalog_name = '{CATALOG}' AND start_time > current_timestamp() - INTERVAL 30 DAYS AND usage_unit = 'ESTIMATED_DBU'
    GROUP BY ALL ORDER BY estimated_dbu DESC""")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. A health check
# MAGIC **Concept.** Trust the service, but measure. Useful numbers per table:
# MAGIC
# MAGIC | Number | Warning sign |
# MAGIC |---|---|
# MAGIC | Average file size | Far below 32 MB on a table larger than 1 GB |
# MAGIC | Commits in the last 24 hours | Thousands. A stream commits too often. |
# MAGIC | Rows copied by merges | Many times more than rows changed |
# MAGIC | Last `OPTIMIZE` | Never, on a table that changes daily |
# MAGIC
# MAGIC **What the code does.** It loads one healthy and one unhealthy table, and then reports all four numbers. The report also reads the operation history, so it shows **why** a table is unhealthy.

# COMMAND ----------

spark.range(300000).selectExpr("id", "uuid() AS payload").write.mode("append").saveAsTable("health_good")
spark.sql("OPTIMIZE health_good")
for i in range(15):
    spark.range(i * 100, (i + 1) * 100).selectExpr("id", "uuid() AS payload").write.mode("append").saveAsTable("health_small_files")

def health(table):
    size = spark.sql(f"DESCRIBE DETAIL {table}").select("numFiles", "sizeInBytes").first()
    metric = lambda name: F.coalesce(F.col("operationMetrics")[name].cast("long"), F.lit(0))
    past = spark.sql(f"DESCRIBE HISTORY {table}").agg(
        F.count(F.when(F.col("timestamp") > F.expr("current_timestamp() - INTERVAL 24 HOURS"), 1)).alias("commits_24h"),
        F.sum(metric("numTargetRowsCopied")).alias("rows_copied"),
        F.max(F.when(F.col("operation") == "OPTIMIZE", F.col("timestamp"))).alias("last_optimize")).first()
    average_kb = round(size["sizeInBytes"] / max(size["numFiles"], 1) / 1024, 1)
    return (table, size["numFiles"], average_kb, past["commits_24h"], past["rows_copied"], str(past["last_optimize"]))

report = [health(t) for t in ("health_good", "health_small_files")]
display(spark.createDataFrame(report, "table_name string, files long, average_kb double, commits_24h long, rows_copied long, last_optimize string"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. From numbers to action
# MAGIC 1. Write the report daily to a table, and look at **trends**. One bad value can be normal.
# MAGIC 2. Small files and many commits: change the trigger interval of the writer. More compaction is only a painkiller.
# MAGIC 3. No `OPTIMIZE` at all: check whether predictive optimization is on, and whether the table gets commits.
# MAGIC 4. Many copied rows: check the clustering key of the merge, or upgrade a v2 table to v3.
# MAGIC
# MAGIC ## 6. Compared with open-source Iceberg
# MAGIC There you own a maintenance workflow for each table: `rewrite_data_files`, `rewrite_manifests`, `expire_snapshots`, `remove_orphan_files`, in this order. If an interviewer asks for the main advantage of managed Iceberg, automatic maintenance is a strong answer.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Predictive optimization replaces your maintenance jobs, also for external writers.
# MAGIC 2. The system table shows its work and its cost.
# MAGIC 3. Fix the writer first. Compaction cannot win against a job that creates garbage every second.
# MAGIC
# MAGIC **Sources:** [Predictive optimization](https://docs.databricks.com/aws/en/optimizations/predictive-optimization), [System table reference](https://docs.databricks.com/aws/en/admin/system-tables/predictive-optimization)
# MAGIC
# MAGIC **Next:** `06_format_versions/01_v3/01_v3_features`
