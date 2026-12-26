# Databricks notebook source
# MAGIC %md
# MAGIC # From Delta or Parquet to managed Iceberg
# MAGIC **Goal:** decide whether to convert at all, and then do it with a short interruption.
# MAGIC
# MAGIC **You will learn**
# MAGIC - When a conversion is the wrong answer
# MAGIC - Copy, catch up, validate, switch
# MAGIC - What you lose

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Ask first: do you need to convert?
# MAGIC **Concept.** Both formats store Parquet. The usual reason to convert is **interoperability**, and there is often a cheaper way:
# MAGIC
# MAGIC | Real need | Better than converting |
# MAGIC |---|---|
# MAGIC | Snowflake or Trino must **read** a Delta table | Turn on Iceberg reads |
# MAGIC | Another engine must **write** | A real reason for managed Iceberg |
# MAGIC | "Iceberg is the standard now" | Not a reason by itself |
# MAGIC
# MAGIC Databricks has **no in-place conversion** from Delta or Parquet to managed Iceberg in its documentation. You copy with `CREATE TABLE ... USING ICEBERG AS SELECT`.
# MAGIC
# MAGIC **What the code does.** It creates a Delta source table that is in use. Change data feed is on, because you need it to catch up later.

# COMMAND ----------

fresh("mig_delta", "mig_iceberg")
spark.sql("""CREATE TABLE mig_delta (id BIGINT, customer_id BIGINT, amount DOUBLE, updated_at TIMESTAMP)
             USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')""")
spark.range(200000).selectExpr("id", "id % 1000 AS customer_id", "id * 1.0D AS amount", "TIMESTAMP'2026-01-01 00:00:00' AS updated_at") \
    .write.mode("append").saveAsTable("mig_delta")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Copy a fixed version
# MAGIC **Concept.** The source keeps changing during the copy. So write down its version first, and copy exactly **this** version. Then you know where the catch-up must start.
# MAGIC
# MAGIC The copy is also the moment to improve the layout: choose good clustering keys and the format version.

# COMMAND ----------

copied_version = current_version("mig_delta")
spark.sql(f"""
CREATE TABLE mig_iceberg
USING ICEBERG CLUSTER BY (customer_id) TBLPROPERTIES ('format-version' = '3')
AS SELECT * FROM mig_delta VERSION AS OF {copied_version}""")
print("copied version", copied_version, "| rows:", spark.table("mig_iceberg").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Catch up
# MAGIC **Concept.** During the copy, the business continued. The change data feed of the Delta source returns everything since the copied version. Apply the newest change per key.
# MAGIC
# MAGIC Repeat this step until the remaining difference is small. Only the last round needs a pause of the writers.

# COMMAND ----------

spark.sql("UPDATE mig_delta SET amount = -1, updated_at = current_timestamp() WHERE id = 5")
spark.sql("DELETE FROM mig_delta WHERE id = 6")
spark.sql("INSERT INTO mig_delta VALUES (900000, 1, 9.0, current_timestamp())")

newest = Window.partitionBy("id").orderBy(F.desc("_commit_version"))
(spark.read.option("readChangeFeed", "true").option("startingVersion", copied_version + 1).table("mig_delta")
    .where("_change_type <> 'update_preimage'").withColumn("rn", F.row_number().over(newest)).where("rn = 1")
    .selectExpr("id", "customer_id", "amount", "updated_at", "_change_type AS change").createOrReplaceTempView("mig_changes"))

spark.sql("""MERGE INTO mig_iceberg t USING mig_changes s ON t.id = s.id
             WHEN MATCHED AND s.change = 'delete' THEN DELETE
             WHEN MATCHED THEN UPDATE SET customer_id = s.customer_id, amount = s.amount, updated_at = s.updated_at
             WHEN NOT MATCHED AND s.change <> 'delete' THEN INSERT (id, customer_id, amount, updated_at)
                  VALUES (s.id, s.customer_id, s.amount, s.updated_at)""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Validate
# MAGIC **Concept.** A row count is not enough. Compare content. A hash per group finds the damaged range quickly and does not depend on the order of rows.

# COMMAND ----------

def fingerprint(table):
    return (spark.table(table).groupBy((F.col("customer_id") % 10).alias("bucket"))
            .agg(F.count("*").alias("n"), F.sum(F.xxhash64("id", "customer_id", "amount", "updated_at").cast("decimal(38,0)")).alias("h")))

different = fingerprint("mig_delta").exceptAll(fingerprint("mig_iceberg")).count()
print("groups that differ:", different)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Switch
# MAGIC **Concept.** The order matters:
# MAGIC
# MAGIC 1. Stop the writers of the old table. Run the last catch-up and the validation.
# MAGIC 2. Switch the **writers** to the new table.
# MAGIC 3. Switch the **readers**. If they use a **view**, this is one statement.
# MAGIC 4. Keep the old table read-only for some weeks. It is your way back.
# MAGIC
# MAGIC **What the code does.** It moves readers with a view, first to the old and then to the new table.

# COMMAND ----------

spark.sql("CREATE OR REPLACE VIEW mig_orders AS SELECT * FROM mig_delta")
print("old:", spark.table("mig_orders").count())
spark.sql("CREATE OR REPLACE VIEW mig_orders AS SELECT * FROM mig_iceberg")
print("new:", spark.table("mig_orders").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. What does not come along
# MAGIC - Table history and time travel
# MAGIC - Grants, tags, row filters and masks. Create them again.
# MAGIC - `CHECK` constraints, generated columns, identity columns
# MAGIC - The Delta change data feed. On Iceberg you need v3 and Databricks Runtime 19 for the automatic one.
# MAGIC - Checkpoints of streams that read the old table
# MAGIC
# MAGIC ## 7. From Parquet
# MAGIC **Concept.** The same steps, but simpler, because Parquet folders have no versions. Read the folder, write the table, and validate. For a large folder, copy it in ranges, for example by month, so that a failure does not cost the whole run.

# COMMAND ----------

folder = f"{FILES}/mig_parquet"
spark.range(1000).selectExpr("id", "id % 12 + 1 AS month").write.mode("overwrite").partitionBy("month").parquet(folder)

fresh("mig_from_parquet")
spark.sql("CREATE TABLE mig_from_parquet (id BIGINT, month INT) USING ICEBERG CLUSTER BY (month) TBLPROPERTIES ('format-version' = '3')")
for month in range(1, 13):
    part = spark.read.parquet(folder).where(F.col("month") == month).select("id", F.col("month").cast("int").alias("month"))
    part.write.mode("overwrite").option("replaceWhere", f"month = {month}").saveAsTable("mig_from_parquet")
print("rows:", spark.table("mig_from_parquet").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. Convert only if another engine must write. For readers, use Iceberg reads.
# MAGIC 2. Copy a fixed version, catch up with the change feed, validate by hash, and switch writers before readers.
# MAGIC 3. The cost is not the copy. It is every job that uses Delta-only features.
# MAGIC
# MAGIC **Try it yourself:** change one amount in `mig_iceberg` and find the group with the fingerprint.
# MAGIC
# MAGIC **Next:** `02_from_other_iceberg_catalogs`
