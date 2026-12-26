# Databricks notebook source
# MAGIC %md
# MAGIC # From Glue, Hive or Snowflake to Unity Catalog
# MAGIC **Goal:** move an existing **Iceberg** table under Unity Catalog.
# MAGIC
# MAGIC **You will learn**
# MAGIC - Copy or register
# MAGIC - The order of steps that avoids data loss
# MAGIC - Which tables cannot be registered

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Two ways
# MAGIC | | Copy (`CREATE TABLE ... AS SELECT`) | **Register** (Beta) |
# MAGIC |---|---|---|
# MAGIC | Data | Written again | Stays where it is |
# MAGIC | Iceberg snapshots | Lost | Kept, visible for Iceberg clients |
# MAGIC | Databricks history | Starts new | Starts new |
# MAGIC | Old table | Stays usable | Must be removed from the old catalog |
# MAGIC | Way back | Easy | `UNREGISTER` (Beta) |
# MAGIC | Good for | Small and medium tables, or a new layout | Very large tables |
# MAGIC
# MAGIC **Trap:** `DEEP CLONE` of a **foreign** Iceberg table creates a **Delta** table. To get managed Iceberg, use the copy.
# MAGIC
# MAGIC **What the code does.** It prints the copy statement. Replace the names with your foreign catalog.

# COMMAND ----------

print(f"""
CREATE TABLE `{CATALOG}`.`{SCHEMA}`.orders
USING ICEBERG CLUSTER BY (customer_id) TBLPROPERTIES ('format-version' = '3')
AS SELECT * FROM glue_catalog.sales.orders;
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Register without copying
# MAGIC **Concept.** You give Unity Catalog the location of the current `metadata.json`, and it takes over the table. This works because one Iceberg metadata file describes the complete table.
# MAGIC
# MAGIC **Status in December 2026:** Beta. An administrator must turn on the preview, and the SQL form needs Databricks Runtime **19** or later.
# MAGIC
# MAGIC **The steps, in this order**
# MAGIC 1. **Stop all writers** and the maintenance jobs of the old catalog.
# MAGIC 2. Write down the current metadata location.
# MAGIC 3. Remove the table from the old catalog **without deleting files**.
# MAGIC 4. Register it.
# MAGIC 5. Compare the snapshot ID with the metadata file, and test some queries.
# MAGIC 6. Create the grants, then switch the engines to Unity Catalog.
# MAGIC
# MAGIC **Why step 1 includes maintenance:** after registration, new files belong to Unity Catalog. The orphan cleanup of the old catalog does not know them and would **delete** them.

# COMMAND ----------

print(f"""
CREATE TABLE `{CATALOG}`.`{SCHEMA}`.orders
USING ICEBERG
WITH METADATA_PATH 's3://my-bucket/warehouse/orders/metadata/00042-3f1c.metadata.json';
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Check before you start
# MAGIC **Concept.** The documentation lists tables that **cannot** be registered. The common ones:
# MAGIC
# MAGIC - Format version 1
# MAGIC - v2 tables that have **delete files**, or that are set to merge-on-read
# MAGIC - v3 tables with delete files other than deletion vectors, or without row lineage
# MAGIC - A Parquet codec other than `zstd` in the table properties
# MAGIC - Files outside the root location of the table
# MAGIC - Columns of type `UUID`, `TIME` or `fixed`
# MAGIC
# MAGIC So a typical merge-on-read table from Flink must be **compacted first** and switched to copy-on-write, in the old platform.
# MAGIC
# MAGIC **What the code does.** It checks a metadata file for some of these points. The example is a small dictionary. For a real table, load the JSON file.

# COMMAND ----------

def blockers(meta):
    found, props = [], meta.get("properties", {})
    if meta["format-version"] < 2:
        found.append("format version 1")
    if any(props.get(f"write.{op}.mode") == "merge-on-read" for op in ("delete", "update", "merge")) and meta["format-version"] == 2:
        found.append("v2 with merge-on-read")
    if props.get("write.parquet.compression-codec", "zstd") != "zstd":
        found.append("codec " + props["write.parquet.compression-codec"])
    current = next((s for s in meta.get("snapshots", []) if s["snapshot-id"] == meta.get("current-snapshot-id")), {})
    if meta["format-version"] == 2 and int(current.get("summary", {}).get("total-delete-files", 0)) > 0:
        found.append("delete files in the current snapshot")
    for schema in meta.get("schemas", []):
        found += [f"type of column {f['name']}" for f in schema["fields"] if str(f["type"]).startswith(("uuid", "time", "fixed")) and not str(f["type"]).startswith("timestamp")]
    return sorted(set(found)) or ["none found by this check"]

example = {"format-version": 2, "current-snapshot-id": 7, "properties": {"write.merge.mode": "merge-on-read", "write.parquet.compression-codec": "snappy"},
           "snapshots": [{"snapshot-id": 7, "summary": {"total-delete-files": "12"}}],
           "schemas": [{"fields": [{"name": "id", "type": "uuid"}, {"name": "created_at", "type": "timestamptz"}]}]}
print(blockers(example))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. After the move
# MAGIC - The table is **managed**. `DROP TABLE` deletes the original files after the recovery period. To keep the files, use `UNREGISTER`.
# MAGIC - The old partition columns become clustering columns.
# MAGIC - Databricks history starts at the registration, although Iceberg clients still see all snapshots.
# MAGIC
# MAGIC ## 5. From Iceberg to Delta
# MAGIC Sometimes the other direction is right, for example if Databricks is the only engine and you need Delta-only features. `CREATE TABLE ... CLONE iceberg.\`path\`` creates a Delta table from an Iceberg table and can be repeated to pick up changes.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Copy for small tables and new layouts. Register for very large ones.
# MAGIC 2. Stop writers **and maintenance** first. One table has one catalog at any time.
# MAGIC 3. v2 tables with delete files must be compacted before.
# MAGIC
# MAGIC **Sources:** [Register and unregister Iceberg tables](https://docs.databricks.com/aws/en/iceberg/register-unregister), [Clone Iceberg tables](https://docs.databricks.com/aws/en/iceberg/clone)
# MAGIC
# MAGIC **Next:** `09_capstone/01_project/01_cdc_pipeline`
