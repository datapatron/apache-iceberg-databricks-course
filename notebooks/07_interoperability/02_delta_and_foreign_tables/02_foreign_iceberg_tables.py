# Databricks notebook source
# MAGIC %md
# MAGIC # Foreign Iceberg tables
# MAGIC **Goal:** read Iceberg tables that another catalog owns.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The idea
# MAGIC **Concept.** Lakehouse Federation shows the tables of another catalog, such as AWS Glue, a Hive metastore or Snowflake, inside Unity Catalog. The other catalog still owns them:
# MAGIC
# MAGIC - Databricks reads the files **directly** from storage. No data is copied.
# MAGIC - Access is **read-only**.
# MAGIC - Unity Catalog adds its own permissions and lineage on top.
# MAGIC
# MAGIC **The limits that surprise people**
# MAGIC
# MAGIC | Limit | Consequence |
# MAGIC |---|---|
# MAGIC | The table can be **stale** | Run `REFRESH FOREIGN TABLE`, especially before external clients read through the REST endpoint. They do not trigger a refresh. |
# MAGIC | Time travel only to snapshots that were **already read** in Databricks | You cannot audit older states |
# MAGIC | Only the `main` branch | Data on other branches is invisible |
# MAGIC | Tables with `bucket` transforms can be slow with some filters | Test important queries |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Find the foreign tables you have
# MAGIC **Concept.** The information schema shows the type of each table. The code looks through all catalogs that you may see. If the result is empty, your workspace has no foreign Iceberg tables, or you lack permission.

# COMMAND ----------

try_feature("SELECT on system.information_schema", lambda: display(spark.sql("""
    SELECT table_catalog, table_schema, table_name, table_type, data_source_format
    FROM system.information_schema.tables
    WHERE table_type = 'FOREIGN' AND data_source_format = 'ICEBERG' LIMIT 20""")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Use one
# MAGIC **Concept.** After an administrator created the connection and the foreign catalog, you use normal names. The code prints the statements, because the names depend on your workspace.

# COMMAND ----------

print("""
SHOW TABLES IN glue_catalog.sales;
SELECT * FROM glue_catalog.sales.orders LIMIT 10;
REFRESH FOREIGN TABLE glue_catalog.sales.orders;
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Read, copy or take over?
# MAGIC | Situation | Choice |
# MAGIC |---|---|
# MAGIC | Another team owns and changes the table | Foreign table |
# MAGIC | You need Databricks features or better performance | Copy: `CREATE TABLE ... USING ICEBERG AS SELECT` |
# MAGIC | The old catalog will be switched off | Register it as a managed table, without a copy. See `08_migration`. |
# MAGIC
# MAGIC **The most important rule:** never let two catalogs accept commits for one table. Each one follows its own pointer, so they lose each other's commits, and the cleanup job of one catalog deletes files that the other still needs.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Foreign means that another catalog owns the table. Databricks only reads.
# MAGIC 2. Refresh before you trust the numbers.
# MAGIC 3. One table, one owner.
# MAGIC
# MAGIC **Sources:** [Foreign tables](https://docs.databricks.com/aws/en/tables/foreign), [Iceberg limitations](https://docs.databricks.com/aws/en/iceberg/)
# MAGIC
# MAGIC **Next:** `08_migration/01_to_managed_iceberg/01_from_delta_and_parquet`
