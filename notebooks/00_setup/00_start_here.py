# Databricks notebook source
# MAGIC %md
# MAGIC # Learn Apache Iceberg on Databricks
# MAGIC This course teaches Apache Iceberg with PySpark, for people who already know Spark and Delta Lake.
# MAGIC
# MAGIC **All tables are managed Iceberg tables in Unity Catalog**, created with `USING ICEBERG` in your normal Databricks session. There is nothing to install and no extra server.
# MAGIC
# MAGIC **How each notebook works**
# MAGIC - A text cell explains the concept. The code cell below it shows the concept.
# MAGIC - Each notebook runs from the top to the bottom, and can be run again.
# MAGIC - Notebooks end with key points, an exercise and the official sources.
# MAGIC
# MAGIC ## Two views of Iceberg
# MAGIC The course separates two things, because interviews and other platforms expect both:
# MAGIC
# MAGIC | | Where you see it |
# MAGIC |---|---|
# MAGIC | **Managed Iceberg on Databricks** | All code cells |
# MAGIC | **Open-source Iceberg**: snapshots, manifests, branches, partition transforms, maintenance procedures | Explained in text, and inspected through the Iceberg REST catalog |
# MAGIC
# MAGIC Databricks does not support some open-source features. Where one is missing, the notebook says so and shows the native way to reach the same goal.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Compute
# MAGIC | Compute | Works for |
# MAGIC |---|---|
# MAGIC | **Serverless** | Recommended. Always has a recent runtime. |
# MAGIC | **Databricks Runtime 18 LTS or later** | Everything except the automatic change data feed |
# MAGIC | Databricks Runtime 19 or later | Also the automatic change data feed |
# MAGIC | Databricks Runtime 16.4 LTS to 17.3 LTS | Only Iceberg v2. Most notebooks create v3 tables and **will fail**. |
# MAGIC
# MAGIC Use *Standard* or *Dedicated* access mode, because both work with Unity Catalog. A small cluster is enough.
# MAGIC
# MAGIC The next cell checks your session.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ./lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Check your environment
# MAGIC **What the code does.** It creates one small v3 table and tests the features that the course uses. Each line of the result says **yes** or shows the reason for a failure.
# MAGIC
# MAGIC If the first line fails, the course cannot run on this compute. The other lines affect only single sections, and these sections are skipped automatically.

# COMMAND ----------

def check(name, fn):
    try:
        fn()
        return (name, "yes", "")
    except Exception as error:
        return (name, "no", str(error).strip().split("\n")[0][:200])

def make_table():
    fresh("start_check")
    spark.sql("CREATE TABLE start_check (id BIGINT, v STRING) USING ICEBERG CLUSTER BY (id) TBLPROPERTIES ('format-version' = '3')")
    spark.sql("INSERT INTO start_check VALUES (1, 'a'), (2, 'b')")

def iceberg_rest():
    from databricks.sdk import WorkspaceClient
    WorkspaceClient().api_client.do("GET", f"/api/2.1/unity-catalog/iceberg-rest/v1/catalogs/{CATALOG}/namespaces/{SCHEMA}/tables/start_check")

results = [
    check("Iceberg v3 tables (required)", make_table),
    check("Row lineage", lambda: spark.table("start_check").select("_metadata.row_id").collect()),
    check("Time travel", lambda: spark.read.option("versionAsOf", 0).table("start_check").collect()),
    check("Change data feed (Runtime 19)", lambda: spark.read.option("readChangeFeed", "true").option("startingVersion", 1).table("start_check").collect()),
    check("Iceberg REST catalog (external data access, EXTERNAL USE SCHEMA)", iceberg_rest),
    check("Predictive optimization system table", lambda: spark.sql("SELECT 1 FROM system.storage.predictive_optimization_operations_history LIMIT 1").collect()),
]
print("Spark", spark.version)
display(spark.createDataFrame(results, "feature string, available string, reason string"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Course map
# MAGIC | Folder | Topic | Notebooks |
# MAGIC |---|---|---|
# MAGIC | `01_foundations` | Why Iceberg, first table, metadata tree, catalogs, scan planning, inspection | 6 |
# MAGIC | `02_table_design` | Liquid clustering, partitioning in Iceberg, schema evolution, file sizes | 4 |
# MAGIC | `03_writes` | Append and overwrite, merge, deletion vectors, conflicts, transactions, streaming | 6 |
# MAGIC | `04_snapshots` | Time travel, write-audit-publish, change data | 3 |
# MAGIC | `05_maintenance` | `OPTIMIZE`, `VACUUM`, predictive optimization and health | 3 |
# MAGIC | `06_format_versions` | v3 features, upgrade and downgrade | 2 |
# MAGIC | `07_interoperability` | PyIceberg, other engines, Iceberg reads on Delta, foreign tables | 4 |
# MAGIC | `08_migration` | From Delta and Parquet, from other Iceberg catalogs | 2 |
# MAGIC | `09_capstone` | A CDC pipeline from landing to report | 1 |
# MAGIC | `10_interview_questions` | Questions by topic, comparison, scenarios, traps, coding | 10 |
# MAGIC
# MAGIC ## 4. Study plans
# MAGIC **One week, about one hour per day**
# MAGIC 1. `01_foundations`
# MAGIC 2. `02_table_design`
# MAGIC 3. `03_writes`
# MAGIC 4. `04_snapshots` and `05_maintenance`
# MAGIC 5. `06_format_versions` and `07_interoperability`
# MAGIC 6. `08_migration` and `09_capstone`
# MAGIC 7. `10_interview_questions`
# MAGIC
# MAGIC **One evening before an interview**
# MAGIC 1. `01_foundations/02_architecture/01_metadata_tree`
# MAGIC 2. `03_writes/02_row_level_deletes/01_deletion_vectors`
# MAGIC 3. `07_interoperability/02_delta_and_foreign_tables/01_delta_with_iceberg_reads`
# MAGIC 4. `10_interview_questions`: comparison and trap questions
# MAGIC
# MAGIC ## 5. Iceberg and Delta on Databricks in one table
# MAGIC | Topic | Managed Iceberg | Delta |
# MAGIC |---|---|---|
# MAGIC | Create | `USING ICEBERG` | `USING DELTA`, or nothing |
# MAGIC | Layout | `CLUSTER BY` | `CLUSTER BY` |
# MAGIC | History and undo | `DESCRIBE HISTORY`, `RESTORE` | The same |
# MAGIC | External engines may write | **Yes**, through the REST catalog | Not as Iceberg clients |
# MAGIC | Change data feed | Automatic on v3, Runtime 19 | Yes |
# MAGIC | `CHECK` constraints, generated columns, shallow clone | No | Yes |
# MAGIC | `AUTO CDC` target | No | Yes |
# MAGIC
# MAGIC ## 6. If something fails
# MAGIC | Message or symptom | Reason and fix |
# MAGIC |---|---|
# MAGIC | `USING ICEBERG` or format version 3 is not supported | The runtime is too old. Use serverless or Databricks Runtime 18 LTS or later. |
# MAGIC | `hive_metastore` cannot hold managed Iceberg tables | Set the widget `catalog` to a Unity Catalog catalog |
# MAGIC | No permission to create a schema | Set both widgets to a schema where you may create tables and volumes |
# MAGIC | "Skipped. This step needs ..." | An optional feature is missing. The notebook continues. |
# MAGIC | Access denied in the REST catalog notebooks | See the requirements in `07_interoperability/01_external_engines/01_rest_catalog_with_pyiceberg` |
# MAGIC
# MAGIC ## 7. Clean up
# MAGIC When you have finished the course, remove everything with the next cell. **Remove the `#` only if the schema contains nothing else.** `CASCADE` deletes all tables and files in it.

# COMMAND ----------

print(f"This would delete everything in {CATALOG}.{SCHEMA}")
# spark.sql(f"DROP SCHEMA `{CATALOG}`.`{SCHEMA}` CASCADE")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sources
# MAGIC The facts about products were checked in the official documentation in **December 2026**. Features in Beta can change, so check them again before you decide something.
# MAGIC
# MAGIC - [Managed Iceberg tables on Databricks](https://docs.databricks.com/aws/en/iceberg/)
# MAGIC - [Iceberg v3 on Databricks](https://docs.databricks.com/aws/en/iceberg/iceberg-v3)
# MAGIC - [Apache Iceberg specification](https://iceberg.apache.org/spec/)
# MAGIC
# MAGIC **Next:** `01_foundations/01_basics/01_why_iceberg`
