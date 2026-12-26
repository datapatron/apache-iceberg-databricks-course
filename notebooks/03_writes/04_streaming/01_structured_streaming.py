# Databricks notebook source
# MAGIC %md
# MAGIC # Streaming into and out of Iceberg
# MAGIC **Goal:** load files as a stream into Iceberg, and process changes from Iceberg as a stream.
# MAGIC
# MAGIC **You will learn**
# MAGIC - Auto Loader into an Iceberg table, exactly once
# MAGIC - Upserts with `foreachBatch`
# MAGIC - What works when an Iceberg table is the **source**

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Files into an Iceberg table
# MAGIC **Concept.** Auto Loader (`cloudFiles`) finds new files. The **checkpoint** remembers which files are done. Each micro-batch is one commit in the table, and a restarted stream does not load a file twice.
# MAGIC
# MAGIC The trigger `availableNow=True` processes everything that is waiting and then stops. It works on every compute type, including serverless, and it creates far fewer small files than a stream that never stops.
# MAGIC
# MAGIC **What the code does.** It writes JSON files to the volume and loads them. Then it adds another file and runs the same stream again. The second run loads only the new file.

# COMMAND ----------

landing, checkpoints = f"{FILES}/stream_landing", f"{FILES}/stream_checkpoints"
clear_folder(landing, checkpoints)
fresh("stream_raw", "stream_current", "stream_changes")

spark.sql("""CREATE TABLE stream_raw (id BIGINT, city STRING, seq BIGINT, source_file STRING)
             USING ICEBERG CLUSTER BY (seq) TBLPROPERTIES ('format-version' = '3')""")

def drop_file(rows):
    spark.createDataFrame(rows, "id long, city string, seq long").coalesce(1).write.mode("append").json(landing)

def load_raw():
    query = (spark.readStream.format("cloudFiles").option("cloudFiles.format", "json")
             .schema("id long, city string, seq long").load(landing)
             .select("*", F.col("_metadata.file_name").alias("source_file"))
             .writeStream.option("checkpointLocation", f"{checkpoints}/raw").trigger(availableNow=True).toTable("stream_raw"))
    query.awaitTermination()

drop_file([(1, "Berlin", 1), (2, "Pune", 2)])
load_raw()
drop_file([(1, "Munich", 3), (3, "Oslo", 4)])
load_raw()
display(spark.table("stream_raw").orderBy("seq"))
display(history("stream_raw").select("version", "operation", "operationMetrics"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Upserts with `foreachBatch`
# MAGIC **Concept.** A stream can append directly. For an upsert you run a `MERGE` for each micro-batch.
# MAGIC
# MAGIC `foreachBatch` can run the same batch **twice** after a failure. So the merge must be idempotent. The comparison `s.seq > t.seq` takes care of this: a repeated batch changes nothing.
# MAGIC
# MAGIC **Which source?** The stream below reads the landing files again with its own checkpoint, so that both tables are independent of each other.

# COMMAND ----------

spark.sql("""CREATE TABLE stream_current (id BIGINT, city STRING, seq BIGINT)
             USING ICEBERG CLUSTER BY (id) TBLPROPERTIES ('format-version' = '3')""")

def upsert(batch, batch_id):
    newest = Window.partitionBy("id").orderBy(F.desc("seq"))
    batch.withColumn("rn", F.row_number().over(newest)).where("rn = 1").drop("rn").createOrReplaceTempView("stream_batch")
    batch.sparkSession.sql("""
        MERGE INTO stream_current t USING stream_batch s ON t.id = s.id
        WHEN MATCHED AND s.seq > t.seq THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")

def load_current():
    (spark.readStream.format("cloudFiles").option("cloudFiles.format", "json")
        .schema("id long, city string, seq long").load(landing)
        .writeStream.option("checkpointLocation", f"{checkpoints}/current").trigger(availableNow=True)
        .foreachBatch(upsert).start().awaitTermination())

load_current()
display(spark.table("stream_current").orderBy("id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. An Iceberg table as a source
# MAGIC **Concept.** This is where the format version matters most:
# MAGIC
# MAGIC | Source table | How to stream from it |
# MAGIC |---|---|
# MAGIC | v3, on Databricks Runtime **19** or later | **Change data feed** with `readChangeFeed`. It returns inserts, updates and deletes. No setup needed. |
# MAGIC | v3 on older runtimes, or v2 | No documented way to stream changes. Use a batch job with version numbers, see `04_snapshots/03_change_data`. |
# MAGIC
# MAGIC A plain `spark.readStream.table("...")` without the change feed is **not clearly documented** for managed Iceberg tables, and answers in the Databricks community contradict each other. Test it on your runtime before you depend on it, and prefer the change feed.
# MAGIC
# MAGIC **What the code does.** It streams all changes from the current table into a history table. The first run returns the present rows as inserts. After one more change, the second run returns only the update.

# COMMAND ----------

def stream_changes():
    (spark.readStream.option("readChangeFeed", "true").table("stream_current")
        .select("id", "city", "seq", F.col("_change_type").alias("change_type"), F.col("_commit_version").alias("commit_version"))
        .writeStream.option("checkpointLocation", f"{checkpoints}/changes").trigger(availableNow=True)
        .toTable("stream_changes").awaitTermination())

def two_runs():
    spark.sql("CREATE TABLE IF NOT EXISTS stream_changes (id BIGINT, city STRING, seq BIGINT, change_type STRING, commit_version BIGINT) USING ICEBERG")
    stream_changes()
    drop_file([(2, "Mumbai", 5)])
    load_current()
    stream_changes()
    display(spark.table("stream_changes").orderBy("commit_version", "id", "change_type"))

try_feature("Databricks Runtime 19 or later (automatic change data feed for Iceberg v3)", two_runs)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. The same in Lakeflow pipelines
# MAGIC **Concept.** In a declarative pipeline you describe the table, and the platform handles checkpoints and retries. This source code belongs in a **pipeline**, not in this notebook:
# MAGIC
# MAGIC ```python
# MAGIC from pyspark import pipelines as dp
# MAGIC
# MAGIC @dp.table(name="orders_raw", format="iceberg", cluster_by=["order_date"])
# MAGIC def orders_raw():
# MAGIC     return (spark.readStream.format("cloudFiles")
# MAGIC             .option("cloudFiles.format", "json")
# MAGIC             .load("/Volumes/main/sales/landing/orders"))
# MAGIC ```
# MAGIC
# MAGIC Facts from the documentation, December 2026:
# MAGIC - Managed Iceberg tables in pipelines are in **Beta**. Iceberg materialized views are in Public Preview.
# MAGIC - Tables that a pipeline creates use Iceberg **v3** by default. Tables from normal SQL use v2.
# MAGIC - **`AUTO CDC` is not supported** with an Iceberg target. Use Delta for that table, or write the merge yourself.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Operating advice
# MAGIC 1. Every stream has its own checkpoint. Two streams with one checkpoint corrupt each other.
# MAGIC 2. Commit every one to five minutes, not every second. Each commit creates metadata and small files.
# MAGIC 3. If a consumer stops for longer than the retention of the history, it cannot continue. Then it needs a full reload.
# MAGIC 4. A schema change in the source table stops the stream. Restart it after you checked the change.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Writing streams to Iceberg works as with Delta.
# MAGIC 2. Make `foreachBatch` idempotent with a sequence check.
# MAGIC 3. Streaming **from** Iceberg needs v3 and Databricks Runtime 19 for the change data feed.
# MAGIC
# MAGIC **Try it yourself:** run `load_raw()` again without a new file. Does the table get a new version?
# MAGIC
# MAGIC **Sources:** [Change data feed](https://docs.databricks.com/aws/en/tables/features/change-data-feed), [Managed Iceberg in pipelines](https://docs.databricks.com/aws/en/ldp/managed-iceberg)
# MAGIC
# MAGIC **Next:** `04_snapshots/01_time_travel/01_time_travel_and_restore`
