# Databricks notebook source
# MAGIC %md
# MAGIC # Upgrade to v3, and the way back
# MAGIC **Goal:** plan an upgrade that does not lock out a reader.
# MAGIC
# MAGIC **You will learn**
# MAGIC - How an upgrade happens, on purpose and by accident
# MAGIC - The downgrade that Databricks documents
# MAGIC - The status of v4

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Before you upgrade
# MAGIC **Concept.** The upgrade itself takes a second. The work is to check the readers. A client that supports only v2 cannot open the table at all after the upgrade.
# MAGIC
# MAGIC **Checklist**
# MAGIC 1. List all engines and their versions. External engines on Databricks tables should use Iceberg client 1.9.2 or later, and must support v3.
# MAGIC 2. Copy the table and test every reader on the copy.
# MAGIC 3. Note the current version number of the table, for the way back.
# MAGIC 4. Upgrade from Databricks. **External engines cannot upgrade** an existing managed table.
# MAGIC
# MAGIC **What the code does.** It creates a v2 table with data and saves the version number.

# COMMAND ----------

fresh("up_orders")
spark.sql("CREATE TABLE up_orders (id BIGINT, status STRING) USING ICEBERG TBLPROPERTIES ('format-version' = '2')")
spark.range(100000).selectExpr("id", "'NEW' AS status").write.mode("append").saveAsTable("up_orders")
v2_version = current_version("up_orders")

def format_version(table):
    return {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}.get("format-version", "not shown")

print("format-version:", format_version("up_orders"), "| table version:", v2_version)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Upgrade
# MAGIC **Concept.** One property. No data file is rewritten. After it, new deletes use deletion vectors, and rows get lineage.

# COMMAND ----------

spark.sql("ALTER TABLE up_orders SET TBLPROPERTIES ('format-version' = '3')")
spark.sql("UPDATE up_orders SET status = 'PAID' WHERE id < 10")
print("format-version:", format_version("up_orders"))
display(history("up_orders").select("version", "operation", "operationMetrics").orderBy(F.desc("version")).limit(3))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Upgrades by accident
# MAGIC **Concept.** On Databricks, some changes upgrade a v2 table to v3 **automatically**:
# MAGIC
# MAGIC - Adding a `VARIANT`, `GEOMETRY` or `GEOGRAPHY` column
# MAGIC - Setting `iceberg.enableDeletionVectors` to `true`
# MAGIC
# MAGIC So a developer who adds one column can lock out an old reader. For shared tables, limit who may run `ALTER TABLE`.

# COMMAND ----------

fresh("up_accident")
spark.sql("CREATE TABLE up_accident (id BIGINT) USING ICEBERG TBLPROPERTIES ('format-version' = '2')")
print("before:", format_version("up_accident"))
try_feature("Databricks Runtime 18 LTS or later", lambda: spark.sql("ALTER TABLE up_accident ADD COLUMN extra VARIANT"))
print("after :", format_version("up_accident"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. The way back
# MAGIC **Concept.** The Iceberg specification has **no downgrade**. Databricks documents one for managed tables: `RESTORE` to a version from before the upgrade, with a setting that allows it. **All changes since then are lost.**
# MAGIC
# MAGIC If you must keep them, copy the current data to a new v2 table instead. That is also the only way in open-source Iceberg.
# MAGIC
# MAGIC **What the code does.** It restores the v2 version. The setting is changed only for this step.

# COMMAND ----------

def downgrade():
    spark.sql("SET spark.databricks.delta.restore.protocolDowngradeAllowed = true")
    try:
        spark.sql(f"RESTORE TABLE up_orders TO VERSION AS OF {v2_version}")
    finally:
        spark.sql("SET spark.databricks.delta.restore.protocolDowngradeAllowed = false")
    print("format-version:", format_version("up_orders"), "| paid rows:", spark.table("up_orders").where("status = 'PAID'").count())

try_feature("compute that allows this Spark setting", downgrade)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Create v2 or v3?
# MAGIC | Situation | Choose |
# MAGIC |---|---|
# MAGIC | New table, only Databricks reads it | v3 |
# MAGIC | Many row changes or several writers | v3. It gives you deletion vectors and row-level concurrency. |
# MAGIC | You need the change data feed | v3 |
# MAGIC | One important reader supports only v2 | v2, with few and large merges |
# MAGIC
# MAGIC Remember the different defaults: normal SQL creates **v2**, and Lakeflow pipelines create **v3**. So always write the version explicitly.
# MAGIC
# MAGIC ## 6. What about v4?
# MAGIC **Status in December 2026:** version 4 is a **draft** in the Iceberg project and not adopted. Do not plan production work on it.
# MAGIC
# MAGIC The main idea is cheaper **small commits**. Today each commit writes at least a manifest, a manifest list and a metadata file. The draft combines the upper levels. It also contains relative file paths, and it forbids new equality deletes.
# MAGIC
# MAGIC **One-sentence story for an interview:** v2 made row changes possible, v3 made them cheap to read, and v4 aims to make small commits cheap to write.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. The upgrade is easy. Checking the readers is the work.
# MAGIC 2. A new `VARIANT` column can upgrade a table silently.
# MAGIC 3. The way back loses later changes. Test on a copy.
# MAGIC
# MAGIC **Try it yourself:** write the list of readers for one of your real tables, with their Iceberg versions.
# MAGIC
# MAGIC **Sources:** [Iceberg v3 on Databricks](https://docs.databricks.com/aws/en/iceberg/iceberg-v3), [Iceberg spec](https://iceberg.apache.org/spec/)
# MAGIC
# MAGIC **Next:** `07_interoperability/01_external_engines/01_rest_catalog_with_pyiceberg`
