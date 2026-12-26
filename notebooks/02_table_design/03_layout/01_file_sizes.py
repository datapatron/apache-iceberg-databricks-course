# Databricks notebook source
# MAGIC %md
# MAGIC # File sizes
# MAGIC **Goal:** recognize a small-file problem, find its cause, and know what Databricks already does for you.
# MAGIC
# MAGIC **You will learn**
# MAGIC - Why small files hurt
# MAGIC - Which automatic features work on managed Iceberg tables
# MAGIC - When manual settings make sense

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Why small files hurt
# MAGIC **Concept.** Each file costs a request to storage, a task, and an entry in the metadata. With 400,000 files of 2 MB, planning and opening files take longer than reading the data.
# MAGIC
# MAGIC Typical causes:
# MAGIC
# MAGIC | Cause | Fix |
# MAGIC |---|---|
# MAGIC | A stream that commits every few seconds | Longer trigger interval |
# MAGIC | Many small batch jobs | Fewer, larger commits |
# MAGIC | Frequent merges that touch a few rows in many files | Clustering on the merge key, deletion vectors |
# MAGIC
# MAGIC **What the code does.** It makes 12 tiny commits and shows the result.

# COMMAND ----------

fresh("size_events")
spark.sql("""CREATE TABLE size_events (id BIGINT, payload STRING) USING ICEBERG
             TBLPROPERTIES ('format-version' = '3', 'iceberg.autoOptimize.autoCompact' = 'false')""")
for i in range(12):
    spark.range(i * 1000, (i + 1) * 1000).selectExpr("id", "uuid() AS payload").write.mode("append").saveAsTable("size_events")
display(detail("size_events"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The three automatic features
# MAGIC **Concept.**
# MAGIC
# MAGIC | Feature | When it works | What it does |
# MAGIC |---|---|---|
# MAGIC | **Optimized writes** | During the write | Shuffles data before writing, so that fewer and larger files are created |
# MAGIC | **Auto compaction** | Right after a write | Combines small files when enough of them exist |
# MAGIC | **Predictive optimization** | Later, in the background | Runs `OPTIMIZE` where it pays off, on separate serverless compute |
# MAGIC
# MAGIC For managed tables, Databricks chooses the file size from the table size. The documentation says that manual tuning is not needed for them. The demo above switches auto compaction off only to show the problem.
# MAGIC
# MAGIC **What the code does.** It removes that setting and compacts the table once by hand.

# COMMAND ----------

spark.sql("ALTER TABLE size_events UNSET TBLPROPERTIES ('iceberg.autoOptimize.autoCompact')")
result = spark.sql("OPTIMIZE size_events")
display(result.select("metrics.numFilesAdded", "metrics.numFilesRemoved", F.col("metrics.filesRemoved.avg").alias("avg_removed"), F.col("metrics.filesAdded.avg").alias("avg_added")))
display(detail("size_events"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The setting that you may need
# MAGIC **Concept.** `iceberg.targetFileSize` sets the size that `OPTIMIZE` aims for. There are few good reasons to set it:
# MAGIC
# MAGIC - **Smaller**, such as 64 MB, for a table with constant merges, so that each rewrite touches less data.
# MAGIC - **Larger**, for a table that is only scanned in full.
# MAGIC
# MAGIC Measure first. A wrong value stays in the table for years, and it switches off the automatic choice.

# COMMAND ----------

spark.sql("ALTER TABLE size_events SET TBLPROPERTIES ('iceberg.targetFileSize' = '128mb')")
display(spark.sql("SHOW TBLPROPERTIES size_events").where("key LIKE '%targetFileSize%'"))
spark.sql("ALTER TABLE size_events UNSET TBLPROPERTIES ('iceberg.targetFileSize')")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Find the job that creates small files
# MAGIC **Concept.** The average file size tells you **that** there is a problem. The history tells you **who** causes it. Divide written bytes by written files per commit.

# COMMAND ----------

metric = lambda name: F.col("operationMetrics")[name].cast("double")
display(history("size_events").where("operation = 'WRITE'")
        .select("version", metric("numFiles").alias("files"), (metric("numOutputBytes") / metric("numFiles") / 1024).cast("int").alias("avg_kb"))
        .orderBy("avg_kb").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Compared with open-source Iceberg
# MAGIC There you control this yourself: `write.target-file-size-bytes` (512 MB by default), `write.distribution-mode` to shuffle before writing, and the procedure `rewrite_data_files` on a schedule. Know these names for interviews with teams that do not use Databricks.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Small files are a symptom. Find the commit pattern behind them.
# MAGIC 2. On managed tables, start with the automatic behavior and change it only with a measured reason.
# MAGIC 3. Compaction repairs the past. A longer trigger interval repairs the future.
# MAGIC
# MAGIC **Try it yourself:** repeat section 1 without the auto compaction setting and with 60 commits. Look for extra `OPTIMIZE` rows in the history.
# MAGIC
# MAGIC **Source:** [Control data file size](https://docs.databricks.com/aws/en/tables/tune-file-size)
# MAGIC
# MAGIC **Next:** `03_writes/01_batch/01_append_and_overwrite`
