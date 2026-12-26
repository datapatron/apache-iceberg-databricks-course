# Databricks notebook source
# MAGIC %md
# MAGIC # Why Iceberg exists
# MAGIC **Goal:** see the problem that table formats solve, and where Iceberg fits on Databricks.
# MAGIC
# MAGIC **You will learn**
# MAGIC - Why a folder of Parquet files is not a table
# MAGIC - What Iceberg adds, in one sentence
# MAGIC - How Iceberg maps to the Delta concepts you already know

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. A folder of Parquet files is not a table
# MAGIC **Concept.** Before table formats, the Hive convention was "a table is whatever files are in this folder". That gives you three problems:
# MAGIC
# MAGIC | Problem | Why it happens |
# MAGIC |---|---|
# MAGIC | No atomic change | A job that writes 100 files makes them visible one at a time. A crash leaves half of them. |
# MAGIC | No safe concurrent change | Nothing coordinates two writers, or a writer and a reader. |
# MAGIC | Slow planning | The engine must list directories to find files, which is slow and costly on object storage. |
# MAGIC
# MAGIC **What the code does.** It writes a Parquet folder to a volume, then simulates a job that crashed after it wrote part of its output. Look at the row counts: the reader sees the partial output.

# COMMAND ----------

raw_path = f"{FILES}/raw_orders"
good = spark.range(0, 1000).select(F.col("id").alias("order_id"), F.lit("complete").alias("source_job"))
good.write.mode("overwrite").parquet(raw_path)

# A second job was meant to add 1000 rows. It crashed after 300 of them.
partial = spark.range(1000, 1300).select(F.col("id").alias("order_id"), F.lit("crashed").alias("source_job"))
partial.write.mode("append").parquet(raw_path)

display(spark.read.parquet(raw_path).groupBy("source_job").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. What Iceberg changes
# MAGIC **Concept.** Iceberg is a **table format**: a specification for metadata that says exactly which files belong to the table at each moment. Parquet is a **file format**: it describes the bytes inside one file. Iceberg tables on Databricks always store their data in Parquet.
# MAGIC
# MAGIC The key idea: **a table is a list of files recorded in metadata, not the contents of a folder.** A write becomes visible only when new metadata is published in one atomic step.
# MAGIC
# MAGIC **What the code does.** It creates a managed Iceberg table and runs a write that fails halfway, because one row cannot be converted. The table is unchanged after the failure. There is no partial result.

# COMMAND ----------

fresh("why_orders")
good.write.format("iceberg").saveAsTable("why_orders")

def failing_write():
    bad = spark.range(1000, 2000).selectExpr("id AS order_id", "CASE WHEN id = 1900 THEN raise_error('job crashed') ELSE 'second' END AS source_job")
    bad.write.mode("append").saveAsTable("why_orders")

expect_error(failing_write)
print("Rows in the table:", spark.table("why_orders").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The features that follow from this
# MAGIC Once the file list lives in versioned metadata, most features are a consequence:
# MAGIC
# MAGIC | Feature | How it follows |
# MAGIC |---|---|
# MAGIC | ACID commits | Publishing one new metadata version is atomic |
# MAGIC | Time travel | Old file lists are kept until cleanup |
# MAGIC | Fast planning | File statistics are in metadata, so no directory listing is needed |
# MAGIC | Safe schema changes | Columns are tracked by ID, not by name or position |
# MAGIC | Many engines | The spec is public, so Spark, Flink, Trino, Snowflake, Databricks and others implement it |
# MAGIC
# MAGIC **What the code does.** It makes two more commits, then reads the table as it was before them.

# COMMAND ----------

before = current_version("why_orders")
spark.range(1000, 1500).select(F.col("id").alias("order_id"), F.lit("second").alias("source_job")).write.mode("append").saveAsTable("why_orders")
spark.sql("DELETE FROM why_orders WHERE order_id < 200")

print("Now   :", spark.table("why_orders").count())
print("Before:", spark.sql(f"SELECT count(*) FROM why_orders VERSION AS OF {before}").first()[0])
display(history("why_orders"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Three meanings of "Iceberg on Databricks"
# MAGIC **Concept.** Keep these apart. Many wrong answers in interviews come from mixing them.
# MAGIC
# MAGIC | Kind of table | Who owns it | Databricks | Other engines |
# MAGIC |---|---|---|---|
# MAGIC | **Managed Iceberg** (`USING ICEBERG`) | Unity Catalog | Read and write | Read and write, through the Iceberg REST catalog |
# MAGIC | **Delta with Iceberg reads** (UniForm) | Unity Catalog, as Delta | Read and write | Read only |
# MAGIC | **Foreign Iceberg** | Another catalog, such as Glue or Snowflake | Read only | Through the other catalog |
# MAGIC
# MAGIC This course uses managed Iceberg. Folder `07_interoperability` covers the other two.
# MAGIC
# MAGIC ## 5. Map from Delta to Iceberg
# MAGIC You know Delta well, so use it as your anchor. The third column shows what you type on Databricks.
# MAGIC
# MAGIC | Delta | Iceberg specification | Managed Iceberg on Databricks |
# MAGIC |---|---|---|
# MAGIC | `_delta_log` commits | `metadata.json`, one per commit, pointing to a **complete** tree | Same as the specification, stored by Unity Catalog |
# MAGIC | Version number | Snapshot ID, a random long | You use **version numbers**. External engines see snapshot IDs. |
# MAGIC | `CLUSTER BY` | Partition spec and sort order | `CLUSTER BY` |
# MAGIC | `OPTIMIZE` | `rewrite_data_files` procedure | `OPTIMIZE` |
# MAGIC | `VACUUM` | `expire_snapshots` and `remove_orphan_files` | Automatic. `VACUUM` also exists. |
# MAGIC | `RESTORE` | `rollback_to_snapshot` | `RESTORE` |
# MAGIC | Shallow clone | Branches and tags | **Neither.** Only deep clone. |
# MAGIC
# MAGIC **The pattern:** the storage follows Iceberg, but the **commands are the ones you know from Delta**.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. Iceberg is a table format. Parquet is a file format.
# MAGIC 2. A table is the set of files its current metadata lists, not the files in a folder.
# MAGIC 3. On Databricks you work with managed Iceberg tables through familiar commands, and other engines see a standard Iceberg table.
# MAGIC
# MAGIC **Try it yourself:** run the same failing write with Parquet files instead of the table, and look into the folder.
# MAGIC
# MAGIC **Next:** `02_first_table`
