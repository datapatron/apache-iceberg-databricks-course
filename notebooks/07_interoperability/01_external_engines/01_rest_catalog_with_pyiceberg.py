# Databricks notebook source
# MAGIC %md
# MAGIC # Your table from outside: the REST catalog and PyIceberg
# MAGIC **Goal:** prove that a managed Iceberg table is open, by reading and writing it **without Spark**.
# MAGIC
# MAGIC **You will learn**
# MAGIC - How an external client connects to Unity Catalog
# MAGIC - The Iceberg view of a table: snapshots, manifests, files
# MAGIC - What external clients may not do
# MAGIC
# MAGIC ## 1. Install PyIceberg
# MAGIC **Concept.** PyIceberg is the official Python library of the Iceberg project. It talks to the catalog over HTTP and reads the files itself. This notebook runs on Databricks, but the same code runs on your laptop.
# MAGIC
# MAGIC The next cell installs it for this notebook only. It needs internet access to PyPI.

# COMMAND ----------

# MAGIC %pip install "pyiceberg[pyarrow]"

# COMMAND ----------

# MAGIC %md
# MAGIC **Restart Python**, so that the notebook uses the new packages and not versions that were loaded before.

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Connect
# MAGIC **Concept.** The endpoint is `/api/2.1/unity-catalog/iceberg-rest`. The **warehouse** is the name of the Unity Catalog catalog.
# MAGIC
# MAGIC **Requirements**
# MAGIC 1. **External data access** is enabled on the metastore.
# MAGIC 2. You have `EXTERNAL USE SCHEMA` on the schema.
# MAGIC 3. The workspace does **not** use *default storage* for this catalog. The documentation says that credential vending does not work there. If your workspace was created with serverless-only defaults, expect this limit.
# MAGIC
# MAGIC **Security.** The code uses the identity of your notebook. On another machine, use OAuth or a token from a secret store, and never write a token into the code.

# COMMAND ----------

from databricks.sdk import WorkspaceClient
from pyiceberg.catalog import load_catalog

def connect():
    config = WorkspaceClient().config
    token = config.authenticate()["Authorization"].removeprefix("Bearer ")
    return load_catalog("uc", **{"type": "rest", "uri": f"{config.host}/api/2.1/unity-catalog/iceberg-rest",
                                 "warehouse": CATALOG, "token": token})

NEEDS = "external data access, EXTERNAL USE SCHEMA, and a catalog that is not on default storage"
uc = try_feature(NEEDS, connect)
print("connected:", uc is not None)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Create and load a table from outside
# MAGIC **Concept.** The client writes Parquet files to your storage with **temporary credentials** from Unity Catalog, and then asks the catalog to commit. The new table is a normal managed Iceberg table.
# MAGIC
# MAGIC **What the code does.** It creates a v2 table, appends two batches and deletes one row. PyIceberg deletes with copy-on-write.

# COMMAND ----------

import pyarrow as pa
NAME = f"{SCHEMA}.py_orders"
fresh("py_orders")

def create_and_load():
    first = pa.table({"order_id": pa.array([1, 2, 3], pa.int64()), "country": ["DE", "IN", "US"], "amount": [10.0, 20.0, 30.0]})
    second = pa.table({"order_id": pa.array([4, 5], pa.int64()), "country": ["IN", "FR"], "amount": [40.0, 50.0]})
    table = uc.create_table(NAME, schema=first.schema, properties={"format-version": "2"})
    table.append(first)
    table.append(second)
    table.delete("order_id = 1")
    return table

table = try_feature(NEEDS, create_and_load) if uc else None
if table:
    print(table.scan(row_filter="amount > 15").to_arrow().to_pandas())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. The Iceberg view
# MAGIC **Concept.** These are Iceberg's metadata tables, which you cannot query in Databricks SQL. They show you the tree from folder `01`:
# MAGIC
# MAGIC | Call | Level of the tree |
# MAGIC |---|---|
# MAGIC | `inspect.snapshots()` | Snapshots, with the location of the manifest list |
# MAGIC | `inspect.manifests()` | Manifests of the current snapshot |
# MAGIC | `inspect.files()` | Data files with statistics |
# MAGIC | `inspect.refs()` | Branches and tags. Here only `main`. |
# MAGIC
# MAGIC **What to look for:** each append has its own snapshot. A delete can create more than one snapshot, depending on the client version.

# COMMAND ----------

if table:
    print(table.inspect.snapshots().select(["committed_at", "snapshot_id", "parent_id", "operation"]).to_pandas())
    print(table.inspect.manifests().select(["path", "added_data_files_count", "existing_data_files_count"]).to_pandas())
    print(table.inspect.files().select(["file_path", "record_count", "file_size_in_bytes"]).to_pandas())
    print(table.inspect.refs().to_pandas())

# COMMAND ----------

# MAGIC %md
# MAGIC **Time travel by snapshot ID.** An external client uses snapshot IDs, not Databricks version numbers.

# COMMAND ----------

if table:
    first_snapshot = table.inspect.snapshots().to_pylist()[0]["snapshot_id"]
    print("rows in the first snapshot:", table.scan(snapshot_id=first_snapshot).to_arrow().num_rows, "| rows now:", table.scan().to_arrow().num_rows)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Back in Databricks
# MAGIC **Concept.** There is no sync step. The commit went through the same catalog, so Spark sees it immediately. The history shows it as well.

# COMMAND ----------

if table:
    display(spark.table("py_orders").orderBy("order_id"))
    display(history("py_orders").select("version", "timestamp", "operation"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Partition evolution becomes clustering
# MAGIC **Concept.** An external client may add a partition field. Unity Catalog understands it as a **clustering key**. This is the only way in which partition evolution works on managed tables.
# MAGIC
# MAGIC **What the code does.** It adds `country` as a partition field from outside, and then asks Databricks for the clustering columns.

# COMMAND ----------

def evolve():
    with table.update_spec() as update:
        update.add_identity("country")
    print("Iceberg spec:", table.spec())
    display(spark.sql("DESCRIBE DETAIL py_orders").select("clusteringColumns", "partitionColumns"))

if table:
    try_feature("a client and runtime that support partition evolution on managed tables", evolve)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. What external clients may not do
# MAGIC - **No maintenance.** They cannot expire snapshots or remove orphan files. Predictive optimization does it.
# MAGIC - **No equality deletes.** Unity Catalog refuses the commit.
# MAGIC - **No upgrade** of an existing table from v2 to v3. They can create a v3 table.
# MAGIC - **No duplicate files.** A commit that adds the same data file twice is refused.
# MAGIC - Some types cannot be created: `UUID`, `Fixed`, `TIME`.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. A managed Iceberg table is a real Iceberg table: any client that speaks the REST catalog API can use it.
# MAGIC 2. Unity Catalog checks permissions and hands out temporary storage credentials.
# MAGIC 3. Snapshot IDs outside, version numbers inside.
# MAGIC
# MAGIC **Try it yourself:** run this code on your laptop with a token from your own user settings.
# MAGIC
# MAGIC **Sources:** [Access from Iceberg clients](https://docs.databricks.com/aws/en/external-access/iceberg), [PyIceberg](https://py.iceberg.apache.org/)
# MAGIC
# MAGIC **Next:** `02_spark_flink_snowflake`
