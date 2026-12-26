# Databricks notebook source
# MAGIC %md
# MAGIC # Liquid clustering
# MAGIC **Goal:** choose and change clustering keys for a managed Iceberg table, and measure the effect.
# MAGIC
# MAGIC **You will learn**
# MAGIC - What `CLUSTER BY` does and when data is actually clustered
# MAGIC - How to choose keys
# MAGIC - How to change keys on a table with data

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The idea
# MAGIC **Concept.** Clustering puts rows with similar key values into the same files. Then each file covers a narrow range, and filters can skip most files.
# MAGIC
# MAGIC On managed Iceberg tables, `CLUSTER BY` is the **only** layout tool. Databricks does not support expression partitions such as `days(ts)`, and it does not apply an Iceberg sort order when it writes.
# MAGIC
# MAGIC **When does it happen?**
# MAGIC
# MAGIC | Moment | What happens |
# MAGIC |---|---|
# MAGIC | Small writes | Usually **not** clustered. The write stays fast. |
# MAGIC | Large writes | Clustered while writing, if the data passes a size threshold (about 1 GB for managed tables under 640 GB) |
# MAGIC | `OPTIMIZE` | Clusters what is not clustered yet, step by step |
# MAGIC | Predictive optimization | Runs `OPTIMIZE` for you in the background |
# MAGIC
# MAGIC So a new table with small appends is **not clustered until something optimizes it**. Many people miss this point.
# MAGIC
# MAGIC **What the code does.** It writes 2 million rows with random customers in four commits. The property `iceberg.targetFileSize` is set very low, only to get several files from a small demo table. Do not copy it to production.

# COMMAND ----------

fresh("clu_orders")
spark.sql("""
CREATE TABLE clu_orders (order_id BIGINT, customer_id BIGINT, order_ts TIMESTAMP, note STRING)
USING ICEBERG
CLUSTER BY (customer_id)
TBLPROPERTIES ('format-version' = '3', 'iceberg.targetFileSize' = '4mb')
""")
for i in range(4):
    (spark.range(i * 500000, (i + 1) * 500000).selectExpr(
        "id AS order_id", "pmod(xxhash64(id), 100000) AS customer_id",
        "TIMESTAMP'2026-01-01 00:00:00' + make_dt_interval(0, 0, CAST(id AS INT)) AS order_ts", "uuid() AS note")
        .write.mode("append").saveAsTable("clu_orders"))
display(file_layout("clu_orders", "customer_id"))
print("must read, total:", candidate_files("clu_orders", "customer_id", 4200, 4210))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Cluster the data now
# MAGIC **Concept.** `OPTIMIZE` compacts small files and clusters them. On a production table you would leave this to predictive optimization. Here you run it to see the effect at once.
# MAGIC
# MAGIC **What to look for:** before, every file covers almost all customers. After, the ranges are narrow and most files can be skipped. The number of files depends on your runtime.

# COMMAND ----------

display(spark.sql("OPTIMIZE clu_orders"))
display(file_layout("clu_orders", "customer_id"))
print("must read, total:", candidate_files("clu_orders", "customer_id", 4200, 4210))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Choose the keys
# MAGIC **Concept.** Take the columns that queries filter or join on most. Rules from the documentation:
# MAGIC
# MAGIC - At most **four** keys. On tables under 10 TB, more keys make filters on a **single** key weaker, so start with one or two.
# MAGIC - High cardinality is fine. That is the big difference from partitioning.
# MAGIC - A key must have statistics, so it must be among the first 32 columns or in `iceberg.dataSkippingStatsColumns`.
# MAGIC - If two columns are strongly related, such as a timestamp and its date, use only one of them.
# MAGIC
# MAGIC **What the code does.** It checks a second filter, on `order_ts`. The table is clustered by customer only, so this filter skips little or nothing.

# COMMAND ----------

print("filter on order_ts, must read, total:",
      candidate_files("clu_orders", "order_ts", "2026-01-03 00:00:00", "2026-01-03 01:00:00"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Change the keys later
# MAGIC **Concept.** You can change keys at any time. This is a metadata change and rewrites **nothing**. New writes and later `OPTIMIZE` runs use the new keys. Existing data keeps the old layout until you ask for more:
# MAGIC
# MAGIC - `OPTIMIZE t FULL` rewrites the files that do not have the current keys.
# MAGIC - `OPTIMIZE t FULL WHERE ...` limits this to a range (Databricks Runtime 18.1 or later).
# MAGIC
# MAGIC **What the code does.** It switches to two keys, reclusters everything, and checks both filters again.

# COMMAND ----------

spark.sql("ALTER TABLE clu_orders CLUSTER BY (customer_id, order_ts)")
display(spark.sql("OPTIMIZE clu_orders FULL"))
print("customer filter, must read, total:", candidate_files("clu_orders", "customer_id", 4200, 4210))
print("time filter,     must read, total:", candidate_files("clu_orders", "order_ts", "2026-01-03 00:00:00", "2026-01-03 01:00:00"))

# COMMAND ----------

# MAGIC %md
# MAGIC **Read the result.** With two keys, both filters skip files, but the customer filter is usually less precise than with one key. This is the trade-off of several keys.
# MAGIC
# MAGIC ## 5. Let Databricks choose
# MAGIC **Concept.** With `CLUSTER BY AUTO`, Databricks selects keys from the real queries. It needs predictive optimization, and on Iceberg it needs format v3. It is a good choice when you do not know the queries yet. If you know them well, name the keys.

# COMMAND ----------

fresh("clu_auto")
try_feature("Iceberg v3 and predictive optimization", lambda: spark.sql(
    "CREATE TABLE clu_auto (id BIGINT, ts TIMESTAMP) USING ICEBERG CLUSTER BY AUTO TBLPROPERTIES ('format-version' = '3')"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Clustering on format v2
# MAGIC **Concept.** Iceberg v2 has no deletion vectors and no row tracking. If you use `CLUSTER BY` on a v2 table, you must turn both off **explicitly**. This error is common when people copy examples.

# COMMAND ----------

fresh("clu_v2")
try_feature("Databricks Runtime 16.4 LTS or later", lambda: spark.sql("""
CREATE TABLE clu_v2 (id BIGINT, ts TIMESTAMP) USING ICEBERG CLUSTER BY (id)
TBLPROPERTIES ('format-version' = '2', 'delta.enableRowTracking' = 'false', 'delta.enableDeletionVectors' = 'false')"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. `CLUSTER BY` declares the layout. `OPTIMIZE` or a large write creates it.
# MAGIC 2. One or two keys are best for most tables. High cardinality is allowed.
# MAGIC 3. Changing keys is free. Reclustering old data is a separate decision.
# MAGIC
# MAGIC **Try it yourself:** change the keys to `(order_ts)` without `FULL`, run a plain `OPTIMIZE`, and check whether old files changed.
# MAGIC
# MAGIC **Source:** [Liquid clustering](https://docs.databricks.com/aws/en/tables/clustering)
# MAGIC
# MAGIC **Next:** `02_partitioning_in_iceberg`
