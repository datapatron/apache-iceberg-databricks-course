# Databricks notebook source
# MAGIC %md
# MAGIC # Catalogs and commits
# MAGIC **Goal:** explain how a commit becomes atomic, and what Unity Catalog does in it.
# MAGIC
# MAGIC **You will learn**
# MAGIC - Why Iceberg needs a catalog
# MAGIC - The steps of a commit
# MAGIC - What happens when two writers commit at once

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. What the catalog does
# MAGIC **Concept.** The Iceberg catalog has one critical job: it knows which metadata file is **current**, and it changes this pointer **atomically**.
# MAGIC
# MAGIC A commit says: "Replace metadata file A with B, but only if A is still current." This is called **compare-and-swap**. If another writer was faster, A is no longer current and the commit is refused. The writer then tries again on top of the new state.
# MAGIC
# MAGIC | Catalog type | Pointer stored in | Notes |
# MAGIC |---|---|---|
# MAGIC | **REST catalog** | Behind an HTTP API | The modern standard. **Unity Catalog** implements it. So do Polaris, Glue and others. |
# MAGIC | Hive Metastore | A table property | Common in older platforms |
# MAGIC | JDBC | A database row | Simple, needs client drivers everywhere |
# MAGIC | Hadoop | File names in storage | Not safe on object storage, deprecated |
# MAGIC
# MAGIC **One rule for every design:** a table has exactly **one** catalog. Two catalogs that both accept commits for a table lose data.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The steps of a write
# MAGIC 1. Tasks write new **data files**. Nobody can see them yet.
# MAGIC 2. The writer creates **manifests** for the new files, a **manifest list**, and a new **metadata file**.
# MAGIC 3. It asks the catalog to swap the pointer. This is the commit.
# MAGIC 4. If the swap is refused, the writer checks for a real conflict. If there is none, it rebuilds the metadata and tries again. The data files are reused.
# MAGIC
# MAGIC A crash before step 3 leaves files that no metadata mentions, called **orphan files**. They cost storage but never appear in a query.
# MAGIC
# MAGIC **What the code does.** Four threads append at the same time. Each append is its own commit, and none is lost, because appends do not conflict.

# COMMAND ----------

from concurrent.futures import ThreadPoolExecutor

fresh("commit_events")
spark.sql("CREATE TABLE commit_events (writer INT, n BIGINT) USING ICEBERG TBLPROPERTIES ('format-version' = '3')")

def append(writer):
    spark.range(100).selectExpr(f"{writer} AS writer", "id AS n").write.mode("append").saveAsTable("commit_events")

with ThreadPoolExecutor(4) as pool:
    list(pool.map(append, range(4)))

display(spark.table("commit_events").groupBy("writer").count().orderBy("writer"))
display(history("commit_events"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Snapshot isolation for readers
# MAGIC **Concept.** A reader takes the table state at the start of its query and keeps it. Writers never block readers, and a reader never sees half a commit.
# MAGIC
# MAGIC **What the code does.** It reads a fixed version while a new commit arrives. The fixed read does not change.

# COMMAND ----------

version = current_version("commit_events")
append(99)
print("Fixed version:", spark.read.option("versionAsOf", version).table("commit_events").count())
print("Latest       :", spark.table("commit_events").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. What Unity Catalog adds
# MAGIC **Concept.** An Iceberg catalog only has to manage names and pointers. Unity Catalog also does this:
# MAGIC
# MAGIC | Task | How |
# MAGIC |---|---|
# MAGIC | Permissions | `GRANT SELECT ON TABLE ...`, also checked for external engines |
# MAGIC | **Credential vending** | An external engine gets temporary storage credentials for one table, by default for one hour |
# MAGIC | Lineage and audit | Recorded for workloads on Databricks |
# MAGIC | Maintenance | Predictive optimization, see folder `05` |
# MAGIC | Blocks duplicate files | A commit from an external engine that adds the same data file twice is refused |
# MAGIC
# MAGIC **What the code does.** It shows the table as the catalog sees it, and who has access to it.

# COMMAND ----------

display(spark.sql(f"""SELECT table_name, table_type, data_source_format, created, last_altered
                      FROM `{CATALOG}`.information_schema.tables WHERE table_schema = '{SCHEMA}' AND table_name = 'commit_events'"""))
display(spark.sql("SHOW GRANTS ON TABLE commit_events"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Compared with Delta
# MAGIC Classic Delta commits by creating the next numbered file in `_delta_log`, so **storage** decides who wins. Iceberg always lets the **catalog** decide.
# MAGIC
# MAGIC Databricks is moving Delta in the same direction with **catalog commits**, where Unity Catalog coordinates the commits of a managed table. This also makes transactions over several tables possible. See `03_writes/03_concurrency/02_multi_table_transactions`.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. The atomic swap of one pointer in the catalog is the source of ACID in Iceberg.
# MAGIC 2. Appends from several writers do not conflict. The slower one retries and reuses its data files.
# MAGIC 3. Unity Catalog is an Iceberg REST catalog, plus governance.
# MAGIC
# MAGIC **Try it yourself:** raise the number of threads to 12 and check that no append is missing.
# MAGIC
# MAGIC **Next:** `03_scan_planning`
