# Databricks notebook source
# MAGIC %md
# MAGIC # Compaction with OPTIMIZE
# MAGIC **Goal:** know what `OPTIMIZE` does on a managed Iceberg table, and when you still run it yourself.
# MAGIC
# MAGIC **You will learn**
# MAGIC - The three forms of `OPTIMIZE`
# MAGIC - How to read its metrics
# MAGIC - Why storage grows after compaction

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Why compact?
# MAGIC **Concept.** Compaction does three jobs at once:
# MAGIC
# MAGIC 1. Combines small files into larger ones.
# MAGIC 2. Applies deletion vectors, so that readers have less work.
# MAGIC 3. Clusters rows by the clustering keys.
# MAGIC
# MAGIC It does **not** change the content. Readers and streams are not affected, and on v3 tables it does not conflict with updates.
# MAGIC
# MAGIC **What the code does.** It creates a table with many small commits and some deletes.

# COMMAND ----------

fresh("opt_events")
spark.sql("""CREATE TABLE opt_events (id BIGINT, device INT, payload STRING) USING ICEBERG CLUSTER BY (device)
             TBLPROPERTIES ('format-version' = '3', 'iceberg.autoOptimize.autoCompact' = 'false')""")
for i in range(12):
    spark.range(i * 5000, (i + 1) * 5000).selectExpr("id", "CAST(pmod(xxhash64(id), 1000) AS INT) AS device", "uuid() AS payload") \
        .write.mode("append").saveAsTable("opt_events")
spark.sql("DELETE FROM opt_events WHERE id % 50 = 0")
display(detail("opt_events"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Run it and read the metrics
# MAGIC **Concept.** `numFilesRemoved` and `numFilesAdded` tell you what was combined. Run it a second time: nothing is left to do, so it changes nothing. `OPTIMIZE` is **idempotent**, and the second run costs almost nothing.

# COMMAND ----------

rows_before = spark.table("opt_events").count()
first = spark.sql("OPTIMIZE opt_events").select("metrics.numFilesAdded", "metrics.numFilesRemoved").first()
second = spark.sql("OPTIMIZE opt_events").select("metrics.numFilesAdded", "metrics.numFilesRemoved").first()
print("first run :", first, "\nsecond run:", second)
print("same rows :", rows_before == spark.table("opt_events").count())
display(detail("opt_events"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The forms
# MAGIC | Command | Does | Use it |
# MAGIC |---|---|---|
# MAGIC | `OPTIMIZE t` | Compacts, and clusters what is not clustered yet | The normal form |
# MAGIC | `OPTIMIZE t FULL` | Also rewrites files that do not have the **current** keys | Once, after you changed the keys |
# MAGIC | `OPTIMIZE t FULL WHERE ...` | The same for a range of a clustering key | Large tables, step by step. Databricks Runtime 18.1 or later. |
# MAGIC
# MAGIC `ZORDER BY` is not for these tables. It belongs to partitioned Delta tables and does not work together with liquid clustering.
# MAGIC
# MAGIC **What the code does.** It changes the key and compares a plain run with a full run.

# COMMAND ----------

spark.sql("ALTER TABLE opt_events CLUSTER BY (id)")
metrics = ["metrics.numFilesAdded", "metrics.numFilesRemoved"]
print("plain:", spark.sql("OPTIMIZE opt_events").select(*metrics).first())
print("full :", spark.sql("OPTIMIZE opt_events FULL").select(*metrics).first())
try_feature("Databricks Runtime 18.1 or later", lambda: print("range:", spark.sql("OPTIMIZE opt_events FULL WHERE id < 10000").select(*metrics).first()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Compaction does not free storage
# MAGIC **Concept.** The new files are added and the old files stay, because older versions still need them. Storage goes **up** first. It goes down when the retention time is over and `VACUUM` deletes the old files.
# MAGIC
# MAGIC This is a classic interview trap: "We compacted yesterday, and the storage bill is higher."

# COMMAND ----------

display(history("opt_events").where("operation = 'OPTIMIZE'").select(
    "version", F.col("operationMetrics")["numRemovedBytes"].cast("long").alias("replaced_bytes_kept_for_now"),
    F.col("operationMetrics")["numAddedBytes"].cast("long").alias("new_bytes")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. When do you run it yourself?
# MAGIC With predictive optimization on, almost never. Good reasons:
# MAGIC - After you changed the clustering keys, with `FULL`
# MAGIC - After a large backfill, if users query the data immediately
# MAGIC - If predictive optimization is off, as a scheduled job. Daily is a normal start.
# MAGIC
# MAGIC ## 6. Compared with open-source Iceberg
# MAGIC There you call `rewrite_data_files` with the strategy `binpack` or `sort`, then `rewrite_manifests` for the metadata, and you schedule both. Compaction can also conflict with a running merge, so you limit it to old partitions. On Databricks there is no command for manifests, because the platform manages the metadata.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. `OPTIMIZE` combines files, applies deletes and clusters. The content stays the same.
# MAGIC 2. Use `FULL` only after a change of keys.
# MAGIC 3. Storage goes down after `VACUUM`, not after `OPTIMIZE`.
# MAGIC
# MAGIC **Try it yourself:** compare `candidate_files("opt_events", "id", 100, 200)` before and after the full run.
# MAGIC
# MAGIC **Source:** [Optimize managed Iceberg tables](https://docs.databricks.com/aws/en/iceberg/)
# MAGIC
# MAGIC **Next:** `02_cleanup/01_vacuum_and_retention`
