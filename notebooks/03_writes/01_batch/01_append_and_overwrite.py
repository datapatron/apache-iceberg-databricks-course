# Databricks notebook source
# MAGIC %md
# MAGIC # Append and overwrite
# MAGIC **Goal:** load batches so that a repeated run gives the same result.
# MAGIC
# MAGIC **You will learn**
# MAGIC - Three ways to replace data, and when each is dangerous
# MAGIC - How to make an append idempotent

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Append is not idempotent
# MAGIC **Concept.** A job that fails after its commit, and is started again, appends the data twice. A load is **idempotent** if running it twice has the same effect as running it once.
# MAGIC
# MAGIC **What the code does.** It creates a sales table with three days and shows the problem.

# COMMAND ----------

fresh("batch_sales")
spark.sql("""CREATE TABLE batch_sales (sale_date DATE, store INT, amount DOUBLE)
             USING ICEBERG CLUSTER BY (sale_date) TBLPROPERTIES ('format-version' = '3')""")

def day_batch(day, factor=1.0):
    return spark.range(100).selectExpr(f"DATE'{day}' AS sale_date", "CAST(id % 10 AS INT) AS store", f"id * {factor}D AS amount")

for day in ("2026-01-01", "2026-01-02", "2026-01-03"):
    day_batch(day).write.mode("append").saveAsTable("batch_sales")
day_batch("2026-01-03").write.mode("append").saveAsTable("batch_sales")   # the accidental second run
display(spark.table("batch_sales").groupBy("sale_date").count().orderBy("sale_date"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Replace a range: `replaceWhere`
# MAGIC **Concept.** Delete everything that matches a condition and insert the new rows, in **one commit**. This is the best pattern for "reload day X". It is idempotent, and readers never see the day empty.
# MAGIC
# MAGIC Rows that do not match the condition make the write **fail**. This protects you from a batch that contains the wrong day.

# COMMAND ----------

def reload_day(day, df):
    df.write.mode("overwrite").option("replaceWhere", f"sale_date = DATE'{day}'").saveAsTable("batch_sales")

reload_day("2026-01-03", day_batch("2026-01-03"))
reload_day("2026-01-03", day_batch("2026-01-03"))    # a second run changes nothing
display(spark.table("batch_sales").groupBy("sale_date").count().orderBy("sale_date"))

expect_error(lambda: reload_day("2026-01-03", day_batch("2026-01-01")))

# COMMAND ----------

# MAGIC %md
# MAGIC **An empty batch is a trap.** If the source is empty by mistake, `replaceWhere` still deletes the day. Check the row count of the source before you write.
# MAGIC
# MAGIC ## 3. Replace what the batch contains: `REPLACE USING`
# MAGIC **Concept.** `INSERT ... REPLACE USING (col)` replaces all rows whose `col` appears in the new data. You do not write the condition yourself. It is the modern form of dynamic partition overwrite and works without partitions (Databricks Runtime 17.2 or later).
# MAGIC
# MAGIC | | `replaceWhere` | `REPLACE USING` |
# MAGIC |---|---|---|
# MAGIC | Who decides what is deleted | Your condition | The values in the batch |
# MAGIC | Empty batch | Deletes the range | Deletes nothing |
# MAGIC | Batch with unexpected days | Fails | **Replaces those days too** |
# MAGIC
# MAGIC **Trap:** one late row for an old day replaces the **whole** old day.

# COMMAND ----------

day_batch("2026-01-02", factor=2.0).createOrReplaceTempView("batch_new_day")
try_feature("INSERT REPLACE USING on Iceberg tables, Databricks Runtime 17.2 or later", lambda: spark.sql(
    "INSERT INTO batch_sales REPLACE USING (sale_date) SELECT sale_date, store, amount FROM batch_new_day"))
display(spark.table("batch_sales").groupBy("sale_date").agg(F.count("*").alias("n"), F.sum("amount").alias("total")).orderBy("sale_date"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Replace the whole table
# MAGIC **Concept.** `INSERT OVERWRITE` or `mode("overwrite")` replaces all rows and keeps the table: its permissions, history and properties. Prefer this to `DROP` and `CREATE`, which loses the grants and breaks readers in between.
# MAGIC
# MAGIC To change the schema at the same time, add `overwriteSchema`, or use `CREATE OR REPLACE TABLE`.

# COMMAND ----------

before = current_version("batch_sales")
day_batch("2026-02-01").write.mode("overwrite").saveAsTable("batch_sales")
print("rows now:", spark.table("batch_sales").count(),
      "| rows before:", spark.read.option("versionAsOf", before).table("batch_sales").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. An idempotent append without a key
# MAGIC **Concept.** Sometimes there is no natural range. Then store the **batch ID** with the commit, and check for it before you write. `userMetadata` is a good place, because it is saved in the same commit as the data.
# MAGIC
# MAGIC **Limits:** the check and the commit are two steps, so this protects against a repeated run but not against two runs at the same time. The check also depends on the history, which is kept for 30 days by default.

# COMMAND ----------

def append_once(df, table, batch_id):
    done = spark.sql(f"DESCRIBE HISTORY {table}").where(F.col("userMetadata") == f"batch={batch_id}").count()
    if done:
        return "skipped, already loaded"
    df.write.mode("append").option("userMetadata", f"batch={batch_id}").saveAsTable(table)
    return "loaded"

print(append_once(day_batch("2026-02-02"), "batch_sales", "sales-0202"))
print(append_once(day_batch("2026-02-02"), "batch_sales", "sales-0202"))
print("rows:", spark.table("batch_sales").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. Reload a range with `replaceWhere`. Check that the source is not empty.
# MAGIC 2. `REPLACE USING` follows the data. That is convenient, and dangerous with late rows.
# MAGIC 3. If you must append, record a batch ID in the same commit.
# MAGIC
# MAGIC **Try it yourself:** build a batch that contains one row for `2026-01-01` and 100 rows for a new day. Load it with `REPLACE USING` and explain the result.
# MAGIC
# MAGIC **Source:** [Selective overwrite](https://docs.databricks.com/aws/en/delta/selective-overwrite). The page describes Delta tables, so test these commands on your runtime with Iceberg.
# MAGIC
# MAGIC **Next:** `02_merge_update_delete`
