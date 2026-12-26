# Databricks notebook source
# MAGIC %md
# MAGIC # Time travel and restore
# MAGIC **Goal:** read old versions, undo mistakes, and know how long this works.
# MAGIC
# MAGIC **You will learn**
# MAGIC - Versions and timestamps
# MAGIC - `RESTORE`, and when a repair is better
# MAGIC - The two retention settings

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Read an old version
# MAGIC **Concept.** Old versions stay readable because their files stay in storage. On Databricks you name a **version number** from `DESCRIBE HISTORY`, or a timestamp.
# MAGIC
# MAGIC | Environment | `VERSION AS OF` expects |
# MAGIC |---|---|
# MAGIC | Databricks | A version number, such as `3` |
# MAGIC | Open-source Spark with Iceberg | A snapshot ID, or the name of a branch or tag |
# MAGIC
# MAGIC **What the code does.** It creates four versions and reads old ones with SQL and with PySpark.

# COMMAND ----------

fresh("tt_prices")
spark.sql("CREATE TABLE tt_prices (sku STRING, price DOUBLE) USING ICEBERG TBLPROPERTIES ('format-version' = '3')")
spark.sql("INSERT INTO tt_prices VALUES ('A', 10.0), ('B', 20.0), ('C', 30.0)")
good_version = current_version("tt_prices")
spark.sql("UPDATE tt_prices SET price = price * 100")        # the mistake
spark.sql("INSERT INTO tt_prices VALUES ('D', 40.0)")        # a good change after the mistake
display(history("tt_prices").select("version", "timestamp", "operation"))

display(spark.sql(f"SELECT * FROM tt_prices VERSION AS OF {good_version} ORDER BY sku"))
display(spark.read.option("versionAsOf", good_version).table("tt_prices").orderBy("sku"))

# COMMAND ----------

# MAGIC %md
# MAGIC **By timestamp.** You get the version that was current at that time. The code takes the time of a commit from the history. In reports, a timestamp is more readable, but a version number is exact.

# COMMAND ----------

moment = history("tt_prices").where(f"version = {good_version}").select(F.col("timestamp").cast("string")).first()[0]
display(spark.sql(f"SELECT * FROM tt_prices TIMESTAMP AS OF '{moment}' ORDER BY sku"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Compare two versions
# MAGIC **Concept.** `exceptAll` in both directions shows what changed. It reads both versions completely, so use a filter on large tables.

# COMMAND ----------

now = spark.table("tt_prices")
old = spark.read.option("versionAsOf", good_version).table("tt_prices")
display(now.exceptAll(old).withColumn("side", F.lit("now")).unionByName(old.exceptAll(now).withColumn("side", F.lit("before"))).orderBy("sku", "side"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Repair forward
# MAGIC **Concept.** A restore removes **everything** after the chosen version, including the good row `D`. If good commits followed the mistake, repair only the damaged values with a merge from the old version.

# COMMAND ----------

spark.sql(f"""
MERGE INTO tt_prices t
USING (SELECT * FROM tt_prices VERSION AS OF {good_version}) g ON t.sku = g.sku
WHEN MATCHED AND t.price <> g.price THEN UPDATE SET price = g.price""")
display(spark.table("tt_prices").orderBy("sku"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Restore the whole table
# MAGIC **Concept.** `RESTORE` makes an old version the current one. It writes a **new version**, so the history stays complete and you can undo the restore.
# MAGIC
# MAGIC **Compared with open-source Iceberg:** `rollback_to_snapshot` moves the pointer back to the old snapshot, without a new snapshot.
# MAGIC
# MAGIC **Side effect:** a stream that reads this table can see the restored data as new data and process it twice.

# COMMAND ----------

display(spark.sql(f"RESTORE TABLE tt_prices TO VERSION AS OF {good_version}"))
display(spark.table("tt_prices").orderBy("sku"))
display(history("tt_prices").select("version", "operation", "operationParameters").orderBy(F.desc("version")).limit(2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. How long does it work?
# MAGIC **Concept.** Two things must still exist: the **log entry** and the **data files**.
# MAGIC
# MAGIC | Property on Iceberg tables | Default | Controls |
# MAGIC |---|---|---|
# MAGIC | `iceberg.logRetentionDuration` | 30 days | How long versions appear in the history |
# MAGIC | `iceberg.deletedFileRetentionDuration` | 7 days | How long old data files are kept |
# MAGIC
# MAGIC So plan on **7 days**. On managed tables, Databricks refuses time travel beyond the second value, even if the files still exist. A longer time costs storage, because all replaced files are kept.
# MAGIC
# MAGIC The property also sets the retention for `VACUUM`. For a version that you need for months or years, keep a copy as in the next section.

# COMMAND ----------

try_feature("a runtime that supports retention settings on Iceberg tables", lambda: spark.sql(
    "ALTER TABLE tt_prices SET TBLPROPERTIES ('iceberg.deletedFileRetentionDuration' = 'interval 14 days')"))
display(spark.sql("SHOW TBLPROPERTIES tt_prices"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Keep a version for years
# MAGIC **Concept.** Open-source Iceberg has **tags** for this: a name on a snapshot that protects its files. Managed Iceberg on Databricks has **no tags**. Use a **deep clone**: a full, independent copy.
# MAGIC
# MAGIC A deep clone copies the current data, not the history. It also costs full storage, so keep only what an auditor needs.

# COMMAND ----------

fresh("tt_prices_close_2026_01")
try_feature("predictive optimization on the catalog or schema (documented requirement for DEEP CLONE)", lambda: spark.sql(
    "CREATE TABLE tt_prices_close_2026_01 DEEP CLONE tt_prices"))
if spark.catalog.tableExists("tt_prices_close_2026_01"):
    display(spark.table("tt_prices_close_2026_01"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. Databricks uses version numbers. Open-source Iceberg uses snapshot IDs.
# MAGIC 2. Repair forward if good commits followed the mistake. Restore only if you may lose them.
# MAGIC 3. Time travel is for days, not for years, and it is not a backup.
# MAGIC
# MAGIC **Try it yourself:** undo the restore of section 4.
# MAGIC
# MAGIC **Sources:** [Table history](https://docs.databricks.com/aws/en/tables/history), [Clone Iceberg tables](https://docs.databricks.com/aws/en/iceberg/clone)
# MAGIC
# MAGIC **Next:** `02_safe_publishing/01_write_audit_publish`
