# Databricks notebook source
# MAGIC %md
# MAGIC # Scan planning and data skipping
# MAGIC **Goal:** know why some queries read few files, and how to check it on Databricks.
# MAGIC
# MAGIC **You will learn**
# MAGIC - How statistics in metadata let the engine skip files
# MAGIC - Why the layout of the data decides whether skipping works
# MAGIC - Where to see the real numbers

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. How a scan is planned
# MAGIC **Concept.** Before reading data, the engine uses metadata to reduce the list of files:
# MAGIC
# MAGIC 1. **Manifest list:** skip manifests whose ranges cannot match.
# MAGIC 2. **Manifests:** skip data files whose column **min and max** cannot match.
# MAGIC 3. **Deletion vectors:** find the ones that belong to the remaining files.
# MAGIC 4. **Parquet row groups:** skip parts of a file, again by min and max.
# MAGIC
# MAGIC Databricks collects statistics automatically when it writes to a managed Iceberg table. By default this covers the first 32 columns.
# MAGIC
# MAGIC **The important consequence:** min and max help only if each file covers a **narrow range**. A file with customers 1 to 100,000 can never be skipped for customer 42.
# MAGIC
# MAGIC **What the code does.** It writes the same 200,000 rows to two tables, in ten commits each. In one table the customers are random in each commit. In the other, each commit has its own range of customers.

# COMMAND ----------

fresh("scan_random", "scan_ranges")
for table in ("scan_random", "scan_ranges"):
    spark.sql(f"CREATE TABLE {table} (customer_id BIGINT, order_id BIGINT, amount DOUBLE) USING ICEBERG TBLPROPERTIES ('format-version' = '3')")

for i in range(10):
    ids = spark.range(i * 20000, (i + 1) * 20000)
    ids.selectExpr("pmod(xxhash64(id), 10000) AS customer_id", "id AS order_id", "id * 0.5D AS amount").write.mode("append").saveAsTable("scan_random")
    ids.selectExpr(f"{i} * 1000 + id % 1000 AS customer_id", "id AS order_id", "id * 0.5D AS amount").write.mode("append").saveAsTable("scan_ranges")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Look at the ranges
# MAGIC **Concept.** The helper `file_layout` shows the smallest and largest customer in each file. This is the same information that the manifests hold.
# MAGIC
# MAGIC **What to look for:** in `scan_random` all files cover almost the full range. In `scan_ranges` the ranges do not overlap.

# COMMAND ----------

display(file_layout("scan_random", "customer_id"))
display(file_layout("scan_ranges", "customer_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Count the files that a filter cannot skip
# MAGIC **Concept.** A file must be read if its range overlaps the filter. `candidate_files` counts these files.

# COMMAND ----------

for table in ("scan_random", "scan_ranges"):
    must_read, total = candidate_files(table, "customer_id", 4200, 4210)
    print(f"{table:12} must read {must_read} of {total} files")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. See the real numbers in the query profile
# MAGIC **Concept.** The helper calculates from ranges. The engine's real numbers are in the **query profile**:
# MAGIC
# MAGIC 1. Run the next cell.
# MAGIC 2. Open the query details under the cell. On serverless compute or a SQL warehouse, choose **See performance**, then the query profile. On a classic cluster, open the Spark UI and the SQL tab.
# MAGIC 3. Click the scan and compare **files read** with **files pruned**.
# MAGIC
# MAGIC `EXPLAIN` shows if the filter reached the scan at all. Look for your column in the filters of the scan.

# COMMAND ----------

query = spark.table("scan_ranges").where("customer_id BETWEEN 4200 AND 4210")
query.explain("formatted")
print("rows:", query.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Filters that switch skipping off
# MAGIC **Concept.** Statistics are about the **column**, not about a result calculated from it. If you wrap the column in a function, the engine often cannot use them.
# MAGIC
# MAGIC | Slow | Better |
# MAGIC |---|---|
# MAGIC | `date_format(order_ts, 'yyyy-MM') = '2026-01'` | `order_ts >= '2026-01-01' AND order_ts < '2026-02-01'` |
# MAGIC | `CAST(customer_id AS STRING) = '42'` | `customer_id = 42` |
# MAGIC | `amount * 1.19 > 100` | `amount > 100 / 1.19` |
# MAGIC
# MAGIC **What the code does.** Both queries return the same rows. Compare their pushed filters in the plans.

# COMMAND ----------

spark.table("scan_ranges").where("customer_id = 42").explain("formatted")
spark.table("scan_ranges").where("CAST(customer_id AS STRING) = '42'").explain("formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Choose the columns with statistics
# MAGIC **Concept.** If an important filter column is not among the first 32 columns, name it with `iceberg.dataSkippingStatsColumns`. The setting affects **future writes** only, and columns outside the list lose their statistics, so list every column you filter on.
# MAGIC
# MAGIC Long strings are cut before they are stored in statistics. Long text columns are bad filter columns.

# COMMAND ----------

try_feature("a runtime that supports iceberg.dataSkippingStatsColumns",
            lambda: spark.sql("ALTER TABLE scan_ranges SET TBLPROPERTIES ('iceberg.dataSkippingStatsColumns' = 'customer_id, order_id')"))
display(spark.sql("SHOW TBLPROPERTIES scan_ranges"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. Planning uses metadata only. Files are skipped by the min and max of each column.
# MAGIC 2. Skipping needs clustered data. This is the reason for `CLUSTER BY`.
# MAGIC 3. Filter on the plain column, and confirm with the query profile.
# MAGIC
# MAGIC **Try it yourself:** run `candidate_files` for a filter on `order_id` in both tables. Explain the result.
# MAGIC
# MAGIC **Source:** [Data skipping](https://docs.databricks.com/aws/en/tables/data-skipping)
# MAGIC
# MAGIC **Next:** `04_inspecting_tables`
