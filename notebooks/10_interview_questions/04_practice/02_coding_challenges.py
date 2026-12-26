# Databricks notebook source
# MAGIC %md
# MAGIC # Coding challenges
# MAGIC Short hands-on tasks, as in a live interview. Each task has an **empty cell for your solution**, then a cell with one possible solution.
# MAGIC
# MAGIC **Rule:** try for 10 minutes before you look.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prepare the data
# MAGIC A table with 4,000 orders, written in four commits. Auto compaction is off, so that you see the effect of your own work.

# COMMAND ----------

fresh("ch_orders", "ch_staging")
spark.sql("""CREATE TABLE ch_orders (order_id BIGINT, customer_id BIGINT, amount DOUBLE, status STRING, updated_at TIMESTAMP)
             USING ICEBERG CLUSTER BY (order_id) TBLPROPERTIES ('format-version' = '3', 'iceberg.autoOptimize.autoCompact' = 'false')""")
for d in range(4):
    (spark.range(d * 1000, d * 1000 + 1000).selectExpr(
        "id AS order_id", "id % 100 AS customer_id", "id * 1.0D AS amount", "'NEW' AS status",
        f"TIMESTAMP'2026-01-0{d + 1} 00:00:00' + make_dt_interval(0, 0, cast(id % 1000 as int)) AS updated_at")
        .write.mode("append").saveAsTable("ch_orders"))
print("rows:", spark.table("ch_orders").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Challenge 1: who changed the table?
# MAGIC Return for each commit: the version, the time, the operation, the user and the number of written rows. Newest first.

# COMMAND ----------

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 1
# MAGIC `operationMetrics` is a map with string values, so cast them. The names of the metrics depend on the operation: a merge has `numTargetRowsInserted`, not `numOutputRows`.

# COMMAND ----------

display(spark.sql("DESCRIBE HISTORY ch_orders").orderBy(F.desc("version")).select(
    "version", "timestamp", "operation", "userName", F.col("operationMetrics")["numOutputRows"].cast("long").alias("rows_written")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Challenge 2: deduplicate and upsert
# MAGIC The batch below has duplicates and a row that is older than the table. Merge it so that only the newest version wins.

# COMMAND ----------

dirty = spark.sql("""
SELECT 1L AS order_id, 1L AS customer_id, 50.0D AS amount, 'PAID' AS status, TIMESTAMP'2026-01-05 10:00:00' AS updated_at UNION ALL
SELECT 1L, 1L, 55.0D, 'SHIPPED', TIMESTAMP'2026-01-05 12:00:00' UNION ALL
SELECT 2L, 2L, 99.0D, 'STALE',   TIMESTAMP'2025-12-01 00:00:00' UNION ALL
SELECT 9999L, 9L, 10.0D, 'NEW',  TIMESTAMP'2026-01-05 09:00:00'""")

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 2
# MAGIC Three points that an interviewer looks for: a window function to deduplicate, the timestamp check in the `MATCHED` branch, and a sentence about cost. Here the table is clustered by the merge key, so file skipping works. Say that.

# COMMAND ----------

newest = Window.partitionBy("order_id").orderBy(F.desc("updated_at"))
dirty.withColumn("rn", F.row_number().over(newest)).where("rn = 1").drop("rn").createOrReplaceTempView("ch_clean")
spark.sql("""MERGE INTO ch_orders t USING ch_clean s ON t.order_id = s.order_id
             WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
             WHEN NOT MATCHED THEN INSERT *""")
display(spark.table("ch_orders").where("order_id IN (1, 2, 9999)").orderBy("order_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Challenge 3: what did the last commit change?
# MAGIC Show rows that were added, removed or changed by the most recent commit. Do not use the change data feed.

# COMMAND ----------

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 3
# MAGIC Compare the two newest versions in both directions. Mention the cost: two full reads. On a v3 table you can narrow it first with `_metadata.row_commit_version`, but this column does not show deleted rows.

# COMMAND ----------

last = current_version("ch_orders")
now = spark.read.option("versionAsOf", last).table("ch_orders")
old = spark.read.option("versionAsOf", last - 1).table("ch_orders")
display(now.exceptAll(old).withColumn("side", F.lit("after")).unionByName(old.exceptAll(now).withColumn("side", F.lit("before"))).orderBy("order_id", "side"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Challenge 4: publish only good data
# MAGIC Write a function `load(df)` that adds a batch only if no amount is negative. Readers must never see a bad row, and a second call with the same batch must not create duplicates.

# COMMAND ----------

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 4
# MAGIC A staging table, a check, and one atomic merge. Say what is missing for production: a unique staging name per run, so that two runs do not overwrite each other, and an alert for rejected batches.

# COMMAND ----------

def load(df):
    df.write.format("iceberg").mode("overwrite").saveAsTable("ch_staging")
    if spark.table("ch_staging").where("amount < 0 OR amount IS NULL").count():
        return "rejected"
    spark.sql("MERGE INTO ch_orders t USING ch_staging s ON t.order_id = s.order_id WHEN NOT MATCHED THEN INSERT *")
    return "published"

def one_row(order_id, amount):
    return spark.sql(f"SELECT {order_id}L AS order_id, 1L AS customer_id, {amount}D AS amount, 'NEW' AS status, TIMESTAMP'2026-01-06 00:00:00' AS updated_at")

print(load(one_row(30001, 5.0)), load(one_row(30001, 5.0)), load(one_row(30002, -5.0)))
display(spark.table("ch_orders").where("order_id > 30000"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Challenge 5: make a filter faster, and prove it
# MAGIC Queries filter on `customer_id`. Improve the layout and show with numbers that it helped.

# COMMAND ----------

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 5
# MAGIC Change the clustering key, rewrite **old** files with `FULL`, and compare file ranges before and after. `candidate_files` is a helper of this course. It returns how many files overlap the filter, and how many files exist.
# MAGIC
# MAGIC **Be honest about small data.** This table is tiny, so `OPTIMIZE` may put everything into one file. The method is the same at real size. Also say what you lose: the merge on `order_id` now skips fewer files. A good compromise is `CLUSTER BY (order_id, customer_id)`.

# COMMAND ----------

print("before (candidates, files):", candidate_files("ch_orders", "customer_id", 7, 7))
spark.sql("ALTER TABLE ch_orders CLUSTER BY (customer_id)")
spark.sql("OPTIMIZE ch_orders FULL")
print("after  (candidates, files):", candidate_files("ch_orders", "customer_id", 7, 7))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Challenge 6: repair one customer
# MAGIC A job sets all amounts of customer 7 to zero, and after that a good order arrives. Restore the amounts, and keep the good order.

# COMMAND ----------

good_version = current_version("ch_orders")
spark.sql("UPDATE ch_orders SET amount = 0 WHERE customer_id = 7")
spark.sql("INSERT INTO ch_orders VALUES (40000, 7, 70.0, 'NEW', TIMESTAMP'2026-01-06 00:00:00')")

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 6
# MAGIC `RESTORE` would remove order 40000. So merge only the damaged rows from the good version.

# COMMAND ----------

spark.sql(f"""MERGE INTO ch_orders t
              USING (SELECT order_id, amount FROM ch_orders VERSION AS OF {good_version} WHERE customer_id = 7) g ON t.order_id = g.order_id
              WHEN MATCHED AND t.amount = 0 AND g.amount <> 0 THEN UPDATE SET amount = g.amount""")
print("rows still zero:", spark.table("ch_orders").where("customer_id = 7 AND amount = 0").count(),
      "| order 40000 kept:", spark.table("ch_orders").where("order_id = 40000").count() == 1)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Challenge 7: two tables in one commit
# MAGIC Mark order 10 as `CANCELLED` and write a row to an audit table. Readers must see both changes or none.

# COMMAND ----------

fresh("ch_audit")
spark.sql("CREATE TABLE ch_audit (order_id BIGINT, action STRING, at TIMESTAMP) USING ICEBERG TBLPROPERTIES ('format-version' = '3')")

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 7
# MAGIC `BEGIN ATOMIC` needs Databricks Runtime 18 LTS or later and tables with catalog commits. If it is not available, write the audit row first with a unique ID and make both steps safe to repeat.

# COMMAND ----------

def cancel(order_id):
    for table in ("ch_orders", "ch_audit"):
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.feature.catalogManaged' = 'supported')")
    spark.sql(f"""
    BEGIN ATOMIC
      UPDATE ch_orders SET status = 'CANCELLED' WHERE order_id = {order_id};
      INSERT INTO ch_audit VALUES ({order_id}, 'cancel', current_timestamp());
    END""")

try_feature("Databricks Runtime 18 LTS or later with catalog commits", lambda: cancel(10))
display(spark.table("ch_audit"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## How to talk while you code
# MAGIC 1. Repeat the task in your own words, and ask about duplicates and nulls.
# MAGIC 2. Say the simplest solution first, then improve it.
# MAGIC 3. Name the cost of your query, before you are asked.
