# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Your first managed Iceberg table
# MAGIC **Goal:** create, load, change and inspect a table with PySpark.
# MAGIC
# MAGIC **You will learn**
# MAGIC - `USING ICEBERG` and its PySpark forms
# MAGIC - Which properties you can set, and which belong to Unity Catalog
# MAGIC - What the history shows after each change

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Create a table with SQL
# MAGIC **Concept.** `USING ICEBERG` is the only difference from a Delta table. Without it, Databricks creates Delta.
# MAGIC
# MAGIC - **`format-version`** chooses the Iceberg specification. The default is `2`. This course uses `3`, because version 3 has deletion vectors, row lineage and `VARIANT`. It needs Databricks Runtime **18 LTS** or later.
# MAGIC - **`CLUSTER BY`** sets the layout. It replaces partitioning.
# MAGIC - There is **no `LOCATION`**. Iceberg tables in Unity Catalog are always managed.
# MAGIC
# MAGIC **What the code does.** It creates the table and shows how Databricks describes it. Look for the provider and the type in the output.

# COMMAND ----------

fresh("first_orders")

# COMMAND ----------

fresh("first_orders")
spark.sql("""
CREATE TABLE first_orders (
    order_id    BIGINT NOT NULL COMMENT 'Business key',
    customer_id BIGINT,
    amount      DECIMAL(10,2),
    status      STRING,
    order_ts    TIMESTAMP)
USING ICEBERG
CLUSTER BY (customer_id)
TBLPROPERTIES ('format-version' = '3')
COMMENT 'First table of the Iceberg course'
""")
display(spark.sql("DESCRIBE TABLE EXTENDED first_orders"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Load data with PySpark
# MAGIC **Concept.** For an existing table you do not repeat the format. The table knows it.
# MAGIC
# MAGIC | Form | Use it for |
# MAGIC |---|---|
# MAGIC | `df.write.mode("append").saveAsTable(t)` | Append. Matches columns **by name**. |
# MAGIC | `df.write.insertInto(t)` | Append. Matches columns **by position**, which is easy to get wrong. |
# MAGIC | `df.write.format("iceberg").saveAsTable(t)` | Create a table from a DataFrame |
# MAGIC | `INSERT INTO t ...` | SQL |
# MAGIC
# MAGIC **What the code does.** It appends 10,000 orders.

# COMMAND ----------

orders = spark.range(1, 10001).selectExpr(
    "id AS order_id", "id % 500 AS customer_id", "CAST(id * 0.1 AS DECIMAL(10,2)) AS amount",
    "'NEW' AS status", "TIMESTAMP'2026-01-01 00:00:00' + make_dt_interval(0, 0, CAST(id AS INT)) AS order_ts")
orders.write.format("iceberg").mode("append").saveAsTable("first_orders")
display(spark.table("first_orders").orderBy("order_id").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Change data
# MAGIC **Concept.** `UPDATE`, `DELETE` and `MERGE` work as with Delta. Each statement is one atomic commit.
# MAGIC
# MAGIC On a v3 table, Databricks uses **deletion vectors**: it marks the old rows in a small file and writes the new rows to a new file, instead of rewriting whole data files.

# COMMAND ----------

spark.sql("UPDATE first_orders SET status = 'PAID' WHERE customer_id = 42")
spark.sql("DELETE FROM first_orders WHERE order_id = 1")
display(spark.table("first_orders").groupBy("status").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Read the history
# MAGIC **Concept.** Every commit creates a version. `operationMetrics` is the most useful column: it tells you how many files and rows a commit touched.
# MAGIC
# MAGIC **What to look for:** the update and the delete changed few rows. The metrics show whether they rewrote files or only wrote deletion vectors.

# COMMAND ----------

# MAGIC %sql
# MAGIC describe history first_orders

# COMMAND ----------

display(history("first_orders"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Create a table from a DataFrame
# MAGIC **Concept.** `writeTo` gives you the clearest PySpark form, because the format, clustering and properties are explicit. `create()` fails if the table exists, and `createOrReplace()` replaces it.

# COMMAND ----------

(orders.where("customer_id < 10").writeTo("first_orders_small")
    .using("iceberg").tableProperty("format-version", "3").clusterBy("customer_id").createOrReplace())
display(detail("first_orders_small"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. What you cannot set
# MAGIC **Concept.** Unity Catalog owns the storage, so it also owns some properties. The documentation lists these as **not settable**: `write.data.path`, `write.metadata.path`, `write.location-provider.impl`, `write.format.default` and `write.delete.format.default`.
# MAGIC
# MAGIC Some Delta features do not exist, because Iceberg does not have them: **`CHECK` constraints, generated columns and collations**.
# MAGIC
# MAGIC **What the code does.** It tries to add a `CHECK` constraint. On an Iceberg table you must check the data in the pipeline instead.

# COMMAND ----------

expect_error(lambda: spark.sql("ALTER TABLE first_orders ADD CONSTRAINT positive_amount CHECK (amount > 0)"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Names and Python
# MAGIC **Concept.** You can use every normal way to read the table. There is no special reader. Always use the **table name**: Unity Catalog does not allow access to managed tables by path.

# COMMAND ----------

display(spark.read.table("first_orders").where(F.col("amount") > 990).select("order_id", "amount").orderBy("order_id").limit(3))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. `USING ICEBERG` creates a managed Iceberg table. There is no external variant.
# MAGIC 2. The default format version is 2. Ask for 3 if all your engines support it.
# MAGIC 3. DML and history use the commands you know from Delta.
# MAGIC
# MAGIC **Try it yourself:** create the same table without `USING ICEBERG` and compare the output of `DESCRIBE DETAIL`.
# MAGIC
# MAGIC **Next:** `02_architecture/01_metadata_tree`
