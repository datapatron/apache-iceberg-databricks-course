# Databricks notebook source
# MAGIC %md
# MAGIC # Schema evolution
# MAGIC **Goal:** change a schema safely, and know why Iceberg does not need a rewrite.
# MAGIC
# MAGIC **You will learn**
# MAGIC - Column IDs, and why a rename is safe
# MAGIC - Which type changes are allowed
# MAGIC - Automatic evolution during writes and merges

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Columns have IDs
# MAGIC **Concept.** Iceberg gives each column a permanent **ID** and stores this ID in the data files. Reading matches by ID, so the name is only a label.
# MAGIC
# MAGIC | Change | Effect on files |
# MAGIC |---|---|
# MAGIC | Add a column | None. Old rows return NULL. |
# MAGIC | Rename | None. The ID stays. |
# MAGIC | Drop | None. The data stays in old files but is not read. |
# MAGIC | Reorder | None |
# MAGIC | Add a column with the name of a dropped one | It gets a **new** ID, so old values do not come back |
# MAGIC
# MAGIC **Compared with Delta:** Delta matches by name, unless you turn on **column mapping**. On Iceberg this behavior is always there.
# MAGIC
# MAGIC **What the code does.** It renames, drops and re-adds columns. Check that the old phone numbers do not return, and that no change rewrote a file.

# COMMAND ----------

fresh("schema_customers")
spark.sql("""CREATE TABLE schema_customers (id INT, name STRING, phone STRING)
             USING ICEBERG TBLPROPERTIES ('format-version' = '3')""")
spark.sql("INSERT INTO schema_customers VALUES (1, 'Asha', '111'), (2, 'Ben', '222')")

spark.sql("ALTER TABLE schema_customers RENAME COLUMN name TO full_name")
spark.sql("ALTER TABLE schema_customers DROP COLUMN phone")
spark.sql("ALTER TABLE schema_customers ADD COLUMN phone STRING COMMENT 'New column, new ID'")
spark.sql("ALTER TABLE schema_customers ADD COLUMN country STRING AFTER id")
display(spark.table("schema_customers"))
display(history("schema_customers").select("version", "operation"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Type changes
# MAGIC **Concept.** Iceberg allows only **widening**, where every old value fits into the new type:
# MAGIC
# MAGIC - `INT` to `BIGINT`
# MAGIC - `FLOAT` to `DOUBLE`
# MAGIC - `DECIMAL(p, s)` to a larger `p` with the **same** `s`
# MAGIC
# MAGIC Delta's type widening allows more, for example `INT` to `DECIMAL`. The documentation says that Iceberg does not support those extra changes.
# MAGIC
# MAGIC On Databricks, type widening is a table feature that you turn on. For Iceberg tables the property has the prefix `iceberg.`.

# COMMAND ----------

def widen():
    spark.sql("ALTER TABLE schema_customers SET TBLPROPERTIES ('iceberg.enableTypeWidening' = 'true')")
    spark.sql("ALTER TABLE schema_customers ALTER COLUMN id TYPE BIGINT")
    print("id is now", dict(spark.table("schema_customers").dtypes)["id"])

try_feature("type widening for managed Iceberg tables", widen)
expect_error(lambda: spark.sql("ALTER TABLE schema_customers ALTER COLUMN full_name TYPE INT"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. A write with an extra column
# MAGIC **Concept.** By default, an append with an unknown column fails. This **schema enforcement** protects the table from mistakes. If the change is intended, allow it for this write with `mergeSchema`.
# MAGIC
# MAGIC In SQL, use `INSERT WITH SCHEMA EVOLUTION` (Databricks Runtime 18.1 or later).

# COMMAND ----------

batch = spark.sql("SELECT 3L AS id, 'IN' AS country, 'Chen' AS full_name, '333' AS phone, 'gold' AS tier")
expect_error(lambda: batch.write.mode("append").saveAsTable("schema_customers"))

batch.write.mode("append").option("mergeSchema", "true").saveAsTable("schema_customers")
display(spark.table("schema_customers").orderBy("id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Schema evolution in a merge
# MAGIC **Concept.** `MERGE WITH SCHEMA EVOLUTION` adds columns that exist only in the source. This is useful for CDC feeds, where the source system adds columns.
# MAGIC
# MAGIC **Warning.** Automatic evolution also accepts typing errors: a column `emial` becomes part of your table. Use it in raw layers, and use explicit `ALTER TABLE` in curated layers.

# COMMAND ----------

spark.sql("SELECT 1L AS id, 'DE' AS country, 'Asha' AS full_name, '999' AS phone, 'silver' AS tier, 'a@x.org' AS email").createOrReplaceTempView("schema_changes")
spark.sql("""
MERGE WITH SCHEMA EVOLUTION INTO schema_customers t USING schema_changes s ON t.id = s.id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
display(spark.table("schema_customers").orderBy("id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Default values
# MAGIC **Concept.** Iceberg v3 has two kinds of defaults:
# MAGIC
# MAGIC - **Write default:** used when a new row does not name the column. Databricks supports it.
# MAGIC - **Initial default:** the value that **existing** rows show after you add a column. Databricks does **not** support it, so existing rows return NULL.
# MAGIC
# MAGIC So after you add a column with a default, backfill the old rows if you need a value there.

# COMMAND ----------

fresh("schema_defaults")
def defaults():
    spark.sql("""CREATE TABLE schema_defaults (id INT, row_status STRING DEFAULT 'active')
                 USING ICEBERG TBLPROPERTIES ('format-version' = '3')""")
    spark.sql("INSERT INTO schema_defaults (id) VALUES (1)")
    display(spark.table("schema_defaults"))

try_feature("Databricks Runtime 18 LTS or later (Iceberg v3 write defaults)", defaults)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Schema and time travel
# MAGIC **Concept.** Reading an old version uses the schema **of that version**. Consumers that read old versions must handle the old column names.

# COMMAND ----------

first = spark.sql("DESCRIBE HISTORY schema_customers").where("operation = 'WRITE'").agg(F.min("version")).first()[0]
print("old schema:", spark.read.option("versionAsOf", first).table("schema_customers").columns)
print("new schema:", spark.table("schema_customers").columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Effects on running jobs
# MAGIC - A schema change **conflicts with every concurrent write**. Do it when no writer is active.
# MAGIC - A stream that reads the table **stops** after a schema change and must be restarted.
# MAGIC - `NOT NULL` works. `CHECK` constraints do not exist on Iceberg tables.
# MAGIC - Types without support on Databricks: `UUID`, `Fixed`, `TIME`, and nanosecond timestamps.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Column IDs make add, drop and rename safe, without a rewrite.
# MAGIC 2. Only widening is allowed. For everything else, add a new column, backfill it, and switch.
# MAGIC 3. Allow automatic evolution in raw tables, not in curated ones.
# MAGIC
# MAGIC **Try it yourself:** drop `tier` and read an old version. Is the column still there?
# MAGIC
# MAGIC **Sources:** [Update table schema](https://docs.databricks.com/aws/en/tables/update-schema), [Iceberg v3](https://docs.databricks.com/aws/en/iceberg/iceberg-v3)
# MAGIC
# MAGIC **Next:** `03_layout/01_file_sizes`
