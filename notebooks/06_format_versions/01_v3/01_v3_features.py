# Databricks notebook source
# MAGIC %md
# MAGIC # What Iceberg v3 adds
# MAGIC **Goal:** use the v3 features on Databricks, and explain why each one exists.
# MAGIC
# MAGIC **You will learn**
# MAGIC - Deletion vectors, row lineage, `VARIANT`, geospatial types and defaults
# MAGIC - Which v3 features Databricks does not support
# MAGIC
# MAGIC **Requirement:** Databricks Runtime **18 LTS** or later.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Overview
# MAGIC | Feature | Problem in v2 | On Databricks |
# MAGIC |---|---|---|
# MAGIC | **Deletion vectors** | Position delete files pile up and are slow to read | Yes, on by default |
# MAGIC | **Row lineage** | No way to know which rows changed | Yes, for all v3 tables |
# MAGIC | **`VARIANT`** | JSON as a string is slow, a fixed struct is rigid | Yes |
# MAGIC | **`GEOMETRY`, `GEOGRAPHY`** | No common format for locations | Yes |
# MAGIC | **Default values** | Every writer must know the default | Write default only |
# MAGIC | Multi-argument transforms | `bucket` accepted one column | No |
# MAGIC | Nanosecond timestamps, unknown type | Missing | No |
# MAGIC
# MAGIC **What the code does.** It creates a v3 table with several of these features.

# COMMAND ----------

fresh("v3_events")
spark.sql("""
CREATE TABLE v3_events (
    event_id BIGINT,
    source   STRING DEFAULT 'web',
    payload  VARIANT)
USING ICEBERG
TBLPROPERTIES ('format-version' = '3')
""")
spark.sql("""INSERT INTO v3_events (event_id, payload)
             SELECT 1, parse_json('{"type": "click", "position": {"x": 10, "y": 20}}') UNION ALL
             SELECT 2, parse_json('{"type": "order", "items": [{"sku": "A", "qty": 2}, {"sku": "B", "qty": 1}]}')""")
display(spark.sql("SELECT event_id, source, to_json(payload) AS payload FROM v3_events ORDER BY event_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Query a VARIANT
# MAGIC **Concept.** `VARIANT` stores JSON-like data in a binary form. The engine can jump to one field without parsing the whole text, and each row can have other fields.
# MAGIC
# MAGIC - `payload:type::STRING` reads a path and casts it (Databricks syntax).
# MAGIC - `variant_get(payload, '$.type', 'string')` does the same and also works in open-source Spark.
# MAGIC - `try_variant_get` returns NULL if the cast fails.
# MAGIC
# MAGIC **Design rule:** keep frequent filter columns as normal columns. File skipping and clustering use normal columns.

# COMMAND ----------

display(spark.sql("""
SELECT event_id,
       variant_get(payload, '$.type', 'string')      AS type,
       try_variant_get(payload, '$.position.x', 'int') AS x,
       try_variant_get(payload, '$.items[0].sku', 'string') AS first_sku
FROM v3_events ORDER BY event_id"""))
display(spark.sql("""SELECT event_id, item.pos, to_json(item.value) AS item
                     FROM v3_events, LATERAL variant_explode(variant_get(payload, '$.items')) AS item"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Row lineage
# MAGIC **Concept.** Each row has a permanent ID and the version of its last change. This makes "what changed?" cheap, because readers do not need to compare two versions.
# MAGIC
# MAGIC **What the code does.** It updates one row and compacts the table. The row ID stays the same through both. Only the update changes the commit version.

# COMMAND ----------

def lineage():
    return spark.table("v3_events").select("event_id", "source", F.col("_metadata.row_id").alias("row_id"),
                                           F.col("_metadata.row_commit_version").alias("commit_version")).orderBy("event_id")
display(lineage())
spark.sql("UPDATE v3_events SET source = 'app' WHERE event_id = 2")
spark.sql("OPTIMIZE v3_events")
display(lineage())

# COMMAND ----------

# MAGIC %md
# MAGIC **Two limits.** Deleted rows are not listed anywhere. And the ID is not a business key: a clone or a copy gives new IDs.
# MAGIC
# MAGIC ## 4. Geospatial types
# MAGIC **Concept.** `GEOMETRY` calculates on a plane, and `GEOGRAPHY` calculates on the globe. The number is the coordinate system (SRID), and 4326 is the system of GPS.

# COMMAND ----------

fresh("v3_places")
def places():
    spark.sql("CREATE TABLE v3_places (name STRING, location GEOGRAPHY(4326)) USING ICEBERG TBLPROPERTIES ('format-version' = '3')")
    spark.sql("INSERT INTO v3_places VALUES ('Berlin', ST_GeogFromText('POINT(13.4050 52.5200)')), ('Pune', ST_GeogFromText('POINT(73.8567 18.5204)'))")
    display(spark.sql("SELECT name, ST_AsText(location) AS location FROM v3_places"))

try_feature("Databricks Runtime 18 LTS or later with geospatial functions", places)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Why deletion vectors matter beyond Iceberg
# MAGIC **Concept.** Delta and Iceberg v3 use a compatible bitmap format for deletion vectors, and both track rows. So one set of Parquet files can serve both formats without a rewrite. This is the technical base for Databricks' statement that the formats are growing together.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Name three first: deletion vectors, row lineage, `VARIANT`.
# MAGIC 2. Databricks supports write defaults, but not initial defaults, nanoseconds, or multi-argument transforms.
# MAGIC 3. v3 is only useful if **every** engine that reads the table supports it.
# MAGIC
# MAGIC **Try it yourself:** add a `VARIANT` column to a v2 table and check its format version afterwards.
# MAGIC
# MAGIC **Source:** [Iceberg v3 on Databricks](https://docs.databricks.com/aws/en/iceberg/iceberg-v3)
# MAGIC
# MAGIC **Next:** `02_upgrades/01_upgrade_and_downgrade`
