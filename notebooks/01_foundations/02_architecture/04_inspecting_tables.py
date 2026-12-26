# Databricks notebook source
# MAGIC %md
# MAGIC # Inspecting a table
# MAGIC **Goal:** know which command answers which question about an Iceberg table on Databricks.
# MAGIC
# MAGIC **You will learn**
# MAGIC - `DESCRIBE DETAIL`, `DESCRIBE HISTORY`, `DESCRIBE EXTENDED` and `SHOW TBLPROPERTIES`
# MAGIC - What replaces Iceberg's metadata tables, such as `t.snapshots` and `t.files`

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Two worlds of inspection
# MAGIC **Concept.** In open-source Spark, Iceberg has **metadata tables** that you query with SQL, such as `orders.snapshots`. The Databricks documentation does not describe them for managed tables. You use Databricks commands instead:
# MAGIC
# MAGIC | Question | Open-source Iceberg | Managed Iceberg on Databricks |
# MAGIC |---|---|---|
# MAGIC | Which commits happened? | `t.snapshots`, `t.history` | `DESCRIBE HISTORY t` |
# MAGIC | How many files, how large? | `t.files` | `DESCRIBE DETAIL t` |
# MAGIC | Min and max per file? | `t.files`, `readable_metrics` | Group by `_metadata.file_name` |
# MAGIC | Which properties? | `SHOW TBLPROPERTIES t` | The same |
# MAGIC | Snapshots, manifests, refs? | Metadata tables | PyIceberg through the REST catalog, see `07_interoperability` |
# MAGIC
# MAGIC Know both columns. Interviewers often ask for the open-source names.
# MAGIC
# MAGIC **What the code does.** It creates a table with several commits.

# COMMAND ----------

fresh("inspect_orders")
spark.sql("""CREATE TABLE inspect_orders (order_id BIGINT, region STRING, amount DOUBLE)
             USING ICEBERG CLUSTER BY (region) TBLPROPERTIES ('format-version' = '3')""")
for i in range(5):
    spark.range(i * 1000, (i + 1) * 1000).selectExpr("id AS order_id", "elt(CAST(id % 3 AS INT) + 1, 'EU', 'US', 'APAC') AS region", "id * 1.0D AS amount") \
        .write.mode("append").saveAsTable("inspect_orders")
spark.sql("UPDATE inspect_orders SET amount = 0 WHERE order_id < 10")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Size and layout: `DESCRIBE DETAIL`
# MAGIC **Concept.** One row with the current state. The first number to calculate is the **average file size**. Many files far below 100 MB on a large table mean slow queries. This demo table is tiny, so small files are normal here.

# COMMAND ----------

display(spark.sql("DESCRIBE DETAIL inspect_orders"))
row = detail("inspect_orders").first()
print("format:", row["format"], "| files:", row["numFiles"], "| average file size in KB:", round(row["sizeInBytes"] / max(row["numFiles"], 1) / 1024, 1))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Who did what: `DESCRIBE HISTORY`
# MAGIC **Concept.** One row per version. `operationMetrics` is a map with string values, so cast before you calculate. The names of the metrics depend on the operation.
# MAGIC
# MAGIC **What the code does.** It extracts written files and rows per commit. This is how you find the job that creates small files.

# COMMAND ----------

display(history("inspect_orders").select(
    "version", "operation",
    F.col("operationMetrics")["numFiles"].cast("long").alias("written_files"),
    F.col("operationMetrics")["numOutputRows"].cast("long").alias("written_rows"),
    F.col("operationMetrics")["numUpdatedRows"].cast("long").alias("updated_rows")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Label your commits
# MAGIC **Concept.** You can store your own text with a commit, for example a batch ID or a ticket number. It appears in the column `userMetadata` of the history. This is the Databricks form of Iceberg's custom snapshot properties.

# COMMAND ----------

(spark.range(5000, 5010).selectExpr("id AS order_id", "'EU' AS region", "1.0D AS amount")
    .write.option("userMetadata", "batch=2026-01-31; ticket=DATA-42").mode("append").saveAsTable("inspect_orders"))
display(spark.sql("DESCRIBE HISTORY inspect_orders LIMIT 1").select("version", "operation", "userMetadata"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Properties
# MAGIC **Concept.** Table properties control the behavior. On Iceberg tables, Databricks settings use the prefix **`iceberg.`** where Delta tables use `delta.`. For example, `iceberg.enableDeletionVectors`. Some documentation pages still show the `delta.` prefix for a few settings, such as `delta.enableRowTracking`.

# COMMAND ----------

display(spark.sql("SHOW TBLPROPERTIES inspect_orders"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Inspect many tables at once
# MAGIC **Concept.** `information_schema` lists all tables. Together with `DESCRIBE DETAIL` it gives you a simple inventory.

# COMMAND ----------

tables = [r["table_name"] for r in spark.sql(f"""SELECT table_name FROM `{CATALOG}`.information_schema.tables
          WHERE table_schema = '{SCHEMA}' AND data_source_format = 'ICEBERG' ORDER BY table_name""").collect()]
rows = [(t, *detail(t).select("numFiles", "sizeInBytes").first()) for t in tables]
if rows:
    display(spark.createDataFrame(rows, "table_name string, files long, bytes long").orderBy(F.desc("files")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. `DESCRIBE DETAIL` for the present, `DESCRIBE HISTORY` for the past.
# MAGIC 2. Know the open-source metadata tables by name, and know that Databricks uses other commands.
# MAGIC 3. Label commits with `userMetadata`. It costs nothing and helps in every incident.
# MAGIC
# MAGIC **Try it yourself:** find the commit with the most written files in one of your own tables.
# MAGIC
# MAGIC **Sources:** [Table history](https://docs.databricks.com/aws/en/tables/history), [Table properties](https://docs.databricks.com/aws/en/tables/table-properties)
# MAGIC
# MAGIC **Next:** `02_table_design/01_clustering/01_liquid_clustering`
