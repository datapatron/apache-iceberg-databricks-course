# Databricks notebook source
# MAGIC %md
# MAGIC # Delta tables that Iceberg clients can read (UniForm)
# MAGIC **Goal:** expose a Delta table to Iceberg readers, and know the limits.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. How it works
# MAGIC **Concept.** The data stays in Delta. After a Delta commit, Databricks **also** writes Iceberg metadata that points to the **same Parquet files**. An Iceberg client then reads the table through the REST endpoint. Databricks calls the feature **Iceberg reads**. The older name is **UniForm**.
# MAGIC
# MAGIC Three facts decide most questions:
# MAGIC 1. It is **read-only** for Iceberg clients. Delta is the only way to write.
# MAGIC 2. The metadata is generated **asynchronously**. An Iceberg reader can be slightly behind.
# MAGIC 3. No data is copied.
# MAGIC
# MAGIC **What the code does.** It creates a Delta table with the three needed properties. **Column mapping** is one of them, because Iceberg matches columns by ID and plain Delta matches by name.

# COMMAND ----------

fresh("uniform_orders")
spark.sql("""
CREATE TABLE uniform_orders (id BIGINT, name STRING)
USING DELTA
TBLPROPERTIES (
  'delta.columnMapping.mode' = 'id',
  'delta.enableIcebergCompatV2' = 'true',
  'delta.universalFormat.enabledFormats' = 'iceberg')
""")
spark.sql("INSERT INTO uniform_orders VALUES (1, 'a'), (2, 'b')")
display(spark.table("uniform_orders"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Is the Iceberg metadata up to date?
# MAGIC **Concept.** `DESCRIBE EXTENDED` has a section about the conversion. `converted_delta_version` is the Delta version that Iceberg readers see. If it stays behind, start the sync by hand.

# COMMAND ----------

def sync_and_show():
    spark.sql("MSCK REPAIR TABLE uniform_orders SYNC METADATA")
    display(spark.sql("DESCRIBE EXTENDED uniform_orders").where(
        "lower(col_name) LIKE '%metadata%' OR lower(col_name) LIKE '%converted%' OR lower(col_name) LIKE '%uniform%'"))

try_feature("a Unity Catalog Delta table with Iceberg reads", sync_and_show)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Deletion vectors: v2 or v3 compatibility
# MAGIC **Concept.** Iceberg v2 readers do not know deletion vectors. If they ignored them, they would return deleted rows. So there are two modes:
# MAGIC
# MAGIC | Property | Deletion vectors | Who can read |
# MAGIC |---|---|---|
# MAGIC | `delta.enableIcebergCompatV2` | Must be **off** | Iceberg v2 and v3 clients |
# MAGIC | `delta.enableIcebergCompatV3` | Allowed | Iceberg **v3** clients only. Databricks Runtime 18 LTS or later. |
# MAGIC
# MAGIC An existing table that already has deletion vectors needs a `REORG`, which rewrites files. On a large table this is expensive, so check first. The statement is only printed.

# COMMAND ----------

print("REORG TABLE uniform_orders APPLY (UPGRADE UNIFORM(ICEBERG_COMPAT_VERSION=2));")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Compare the options
# MAGIC | | Delta with Iceberg reads | Managed Iceberg |
# MAGIC |---|---|---|
# MAGIC | Source of truth | Delta log | Iceberg metadata in Unity Catalog |
# MAGIC | External Iceberg **reads** | Yes | Yes |
# MAGIC | External Iceberg **writes** | **No** | Yes |
# MAGIC | Freshness for Iceberg readers | Asynchronous | The same commit |
# MAGIC | `CHECK` constraints, generated columns | Yes | No |
# MAGIC | Shallow clone | Yes | No |
# MAGIC | `AUTO CDC` target in pipelines | Yes | No |
# MAGIC
# MAGIC **Decision:** Databricks is the only writer and other engines read: Delta with Iceberg reads. Another engine must write: managed Iceberg.
# MAGIC
# MAGIC **Trap question: "Can Snowflake write to my Delta table through UniForm?"** No.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. One copy of the data, two kinds of metadata, one writer.
# MAGIC 2. Check `converted_delta_version` when an external reader reports old data.
# MAGIC 3. The V2 mode forbids deletion vectors.
# MAGIC
# MAGIC **Source:** [Read Delta tables with Iceberg clients](https://docs.databricks.com/aws/en/delta/iceberg-reads)
# MAGIC
# MAGIC **Next:** `02_foreign_iceberg_tables`
