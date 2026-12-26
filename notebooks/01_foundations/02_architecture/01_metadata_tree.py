# Databricks notebook source
# MAGIC %md
# MAGIC # The metadata tree
# MAGIC **Goal:** know every level of Iceberg's metadata, and look at the real metadata of a Databricks table.
# MAGIC
# MAGIC **You will learn**
# MAGIC - The path from table name to data file
# MAGIC - What `metadata.json`, a manifest list and a manifest contain
# MAGIC - How to read this metadata for a Unity Catalog table

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ![image_1798299748642.png](./image_1798299748642.png "image_1798299748642.png")
# MAGIC ## 1. The levels
# MAGIC **Concept.** An Iceberg table is a tree. Each level points to the next one:
# MAGIC
# MAGIC | Level | What it is | What it holds |
# MAGIC |---|---|---|
# MAGIC | 1. Catalog | Unity Catalog | Table name, and the location of the **current** metadata file |
# MAGIC | 2. Metadata file | JSON, a new one per commit | Schemas, partition specs, properties, and the list of snapshots |
# MAGIC | 3. Manifest list | Avro, one per snapshot | One row per manifest, with partition ranges |
# MAGIC | 4. Manifest | Avro | One row per data file, with row count and column min and max |
# MAGIC | 5. Data files and deletion vectors | Parquet and Puffin | The rows, and bitmaps of deleted rows |
# MAGIC
# MAGIC **Why a tree?** A reader can skip a whole branch. If a manifest covers only January, a query on March never opens it.
# MAGIC
# MAGIC **Compared with Delta:** the Delta log stores **changes** that a reader replays, starting from a checkpoint. Each Iceberg metadata file describes the **complete** table state.
# MAGIC
# MAGIC **What the code does.** It creates a small table with three commits, so that there is something to inspect.

# COMMAND ----------

fresh("tree_orders")
spark.sql("""CREATE TABLE tree_orders (order_id BIGINT, country STRING, amount DOUBLE)
             USING ICEBERG TBLPROPERTIES ('format-version' = '3')""")
spark.sql("INSERT INTO tree_orders VALUES (1, 'DE', 10.0), (2, 'IN', 20.0)")
spark.sql("INSERT INTO tree_orders VALUES (3, 'US', 30.0), (4, 'IN', 40.0)")
spark.sql("DELETE FROM tree_orders WHERE order_id = 1")
display(history("tree_orders"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Ask the catalog, like an external engine does
# MAGIC **Concept.** You cannot open the files of a managed table by path. But Unity Catalog implements the open **Iceberg REST catalog** API, and its "load table" call returns the content of the current metadata file. This is exactly the first request that Trino, Flink or Snowflake sends.
# MAGIC
# MAGIC **Requirements**, usually set once by an administrator:
# MAGIC 1. **External data access** is enabled on the metastore.
# MAGIC 2. You have `EXTERNAL USE SCHEMA` on this schema. Owning the schema is not enough, so it must be granted.
# MAGIC
# MAGIC **Security.** The full response can also contain temporary storage credentials. The function below returns only the `metadata` part and never prints the rest.
# MAGIC
# MAGIC **What the code does.** It calls the API with the Databricks SDK, which signs in with your notebook's identity. If you lack the permission, the cell explains it and the notebook continues. The example in section 3 shows you what the answer looks like.

# COMMAND ----------

from databricks.sdk import WorkspaceClient

def iceberg_metadata(table):
    path = f"/api/2.1/unity-catalog/iceberg-rest/v1/catalogs/{CATALOG}/namespaces/{SCHEMA}/tables/{table}"
    return WorkspaceClient().api_client.do("GET", path)["metadata"]

meta = try_feature("external data access on the metastore, and EXTERNAL USE SCHEMA on this schema",
                   lambda: iceberg_metadata("tree_orders"))
if meta:
    for key in ("format-version", "table-uuid", "last-sequence-number", "current-schema-id", "current-snapshot-id"):
        print(f"{key:22}", meta.get(key))
    print("top-level keys:", sorted(meta))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Read the metadata file
# MAGIC **Concept.** This is a shortened example of `metadata.json`. Your values differ.
# MAGIC
# MAGIC ```json
# MAGIC {
# MAGIC   "format-version": 3,
# MAGIC   "table-uuid": "5f1c...",
# MAGIC   "last-sequence-number": 3,
# MAGIC   "next-row-id": 4,
# MAGIC   "current-schema-id": 0,
# MAGIC   "schemas": [{"schema-id": 0, "fields": [
# MAGIC       {"id": 1, "name": "order_id", "type": "long",   "required": false},
# MAGIC       {"id": 2, "name": "country",  "type": "string", "required": false},
# MAGIC       {"id": 3, "name": "amount",   "type": "double", "required": false}]}],
# MAGIC   "partition-specs": [{"spec-id": 0, "fields": []}],
# MAGIC   "current-snapshot-id": 812...,
# MAGIC   "refs": {"main": {"snapshot-id": 812..., "type": "branch"}},
# MAGIC   "snapshots": [
# MAGIC     {"snapshot-id": 455..., "sequence-number": 1, "manifest-list": ".../snap-455....avro",
# MAGIC      "summary": {"operation": "append", "added-records": "2"}}, ...]
# MAGIC }
# MAGIC ```
# MAGIC
# MAGIC **Four things to notice**
# MAGIC 1. Every column has an **id**. This makes renames safe.
# MAGIC 2. All snapshots are listed. This is time travel, and it is why the file grows until old snapshots expire.
# MAGIC 3. Each snapshot points to one **manifest list**.
# MAGIC 4. `refs` has the branch `main`. The specification allows more branches, but Databricks supports only this one.
# MAGIC
# MAGIC **What the code does.** It prints the schema and the snapshots of your table from the real metadata.

# COMMAND ----------

if meta:
    schema = next(s for s in meta["schemas"] if s["schema-id"] == meta["current-schema-id"])
    for field in schema["fields"]:
        print("column", field["id"], field["name"], field["type"])
    for snap in meta.get("snapshots", []):
        summary = snap.get("summary", {})
        print("snapshot", snap["snapshot-id"], "| sequence", snap.get("sequence-number"), "|", summary.get("operation"),
              "| added rows", summary.get("added-records"), "| total rows", summary.get("total-records"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Versions and snapshots
# MAGIC **Concept.** You now have two views of the same table:
# MAGIC
# MAGIC - `DESCRIBE HISTORY` shows Databricks **versions**: 0, 1, 2, and so on.
# MAGIC - The Iceberg metadata shows **snapshots** with long random IDs.
# MAGIC
# MAGIC Do not assume that they match one to one. A version can exist without a new snapshot, for example after a property change. In Databricks SQL you always use the version or a timestamp. In an external engine you use the snapshot ID.

# COMMAND ----------

print("Databricks versions:", spark.sql("DESCRIBE HISTORY tree_orders").count())
if meta:
    print("Iceberg snapshots  :", len(meta.get("snapshots", [])))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. From files back to rows
# MAGIC **Concept.** The lowest level is visible in Databricks through the hidden `_metadata` column. Here you see which data file each row comes from. Order 1 is gone, although its data file may still contain it: a deletion vector hides the row.

# COMMAND ----------

display(spark.table("tree_orders").select("*", "_metadata.file_name", "_metadata.file_size").orderBy("order_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. Catalog, metadata file, manifest list, manifest, data file. Learn this chain by heart.
# MAGIC 2. One metadata file describes the complete table, and each snapshot points to one manifest list.
# MAGIC 3. On Databricks you reach this metadata through the REST catalog API, not through file paths.
# MAGIC
# MAGIC **Try it yourself:** run one more insert and load the metadata again. Which values changed?
# MAGIC
# MAGIC **Sources:** [Iceberg table spec](https://iceberg.apache.org/spec/), [Access tables from Iceberg clients](https://docs.databricks.com/aws/en/external-access/iceberg)
# MAGIC
# MAGIC **Next:** `02_catalogs_and_commits`
