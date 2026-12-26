# Databricks notebook source
# MAGIC %md
# MAGIC # Deletion vectors and row-level deletes
# MAGIC **Goal:** understand what happens on storage when you change single rows, on v2 and on v3 tables.
# MAGIC
# MAGIC **You will learn**
# MAGIC - Copy-on-write and merge-on-read
# MAGIC - The three kinds of delete files in the Iceberg specification
# MAGIC - What Databricks supports, and how to remove data physically

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Two strategies
# MAGIC **Concept.** Parquet files cannot be edited. So there are two ways to delete one row:
# MAGIC
# MAGIC | | Copy-on-write | Merge-on-read |
# MAGIC |---|---|---|
# MAGIC | Write | Rewrites the whole file without the row | Writes a small note: "row 17 of this file is deleted" |
# MAGIC | Write cost | High | Low |
# MAGIC | Read cost | None | Small: apply the note |
# MAGIC | Later | Nothing to do | Compaction applies the notes |
# MAGIC
# MAGIC **Decision rule:** how much of each file changes per commit? If it is a few rows, use merge-on-read. If it is a large share, a rewrite is fine. Databricks also makes this choice per file when deletion vectors are on.
# MAGIC
# MAGIC ## 2. Delete files in the specification
# MAGIC | Kind | Version | Says | Databricks managed tables |
# MAGIC |---|---|---|---|
# MAGIC | **Position delete** | v2 | "Row 17 in file A" | Not supported |
# MAGIC | **Equality delete** | v2 and v3 | "All rows with `id = 5`" | Not supported. External commits are refused. |
# MAGIC | **Deletion vector** | v3 | A bitmap for one data file, stored in a Puffin file | **Supported, default on v3** |
# MAGIC
# MAGIC So on Databricks: a **v2** table rewrites files, a **v3** table uses deletion vectors.
# MAGIC
# MAGIC **What the code does.** It creates the same table in both versions and deletes one row in each. Compare the metrics.

# COMMAND ----------

fresh("dv_v2", "dv_v3")
for table, version in (("dv_v2", 2), ("dv_v3", 3)):
    spark.sql(f"CREATE TABLE {table} (id BIGINT, value STRING) USING ICEBERG TBLPROPERTIES ('format-version' = '{version}')")
    spark.range(500000).selectExpr("id", "uuid() AS value").write.mode("append").saveAsTable(table)
    spark.sql(f"DELETE FROM {table} WHERE id = 100")
    metrics = history(table).where("operation = 'DELETE'").first()["operationMetrics"]
    wanted = ("numDeletedRows", "numCopiedRows", "numRemovedFiles", "numAddedFiles", "numDeletionVectorsAdded")
    print(table, {k: metrics.get(k) for k in wanted})

# COMMAND ----------

# MAGIC %md
# MAGIC **Read the result.** On v2, `numCopiedRows` is large: all other rows of the file were written again. On v3, a deletion vector was added and the data file was not rewritten.
# MAGIC
# MAGIC ## 3. Deletion vectors do not pile up
# MAGIC **Concept.** The v3 specification allows **at most one** deletion vector per data file. A second delete in the same file merges the old bitmap into a new one. So the read cost has a limit. With v2 position deletes in open-source Iceberg, many delete files could collect for one data file.

# COMMAND ----------

for i in (200, 300, 400):
    spark.sql(f"DELETE FROM dv_v3 WHERE id = {i}")
display(history("dv_v3").where("operation = 'DELETE'").select(
    "version", F.col("operationMetrics")["numDeletionVectorsAdded"].alias("dv_added"),
    F.col("operationMetrics")["numDeletionVectorsRemoved"].alias("dv_removed")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Updates
# MAGIC **Concept.** An update is a delete plus an insert. The old row gets a bit in the deletion vector, and the new row goes into a new file. Many small updates therefore create many small files, and compaction is still necessary.

# COMMAND ----------

spark.sql("UPDATE dv_v3 SET value = 'changed' WHERE id = 500")
display(spark.table("dv_v3").where("id IN (499, 500)").select("id", "value", "_metadata.file_name"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Remove data physically
# MAGIC **Concept.** A deletion vector **hides** a row. The value is still in the Parquet file. This matters for privacy laws. Three steps remove it:
# MAGIC
# MAGIC 1. `DELETE` the rows.
# MAGIC 2. `REORG TABLE ... APPLY (PURGE)` rewrites the files that have deletion vectors. `OPTIMIZE` may do it, but gives no guarantee.
# MAGIC 3. After the retention time (7 days), `VACUUM` deletes the old files. Until then, **time travel still returns the deleted row**.
# MAGIC
# MAGIC **What the code does.** It runs step 2, and then proves that the row is still reachable through an old version.

# COMMAND ----------

before = history("dv_v3").where("operation = 'WRITE'").agg(F.max("version")).first()[0]
try_feature("REORG on Iceberg v3 tables", lambda: display(spark.sql("REORG TABLE dv_v3 APPLY (PURGE)")))
print("now         :", spark.table("dv_v3").where("id = 100").count())
print("time travel :", spark.read.option("versionAsOf", before).table("dv_v3").where("id = 100").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. External engines
# MAGIC **Concept.** Other engines may change rows in your v3 table, but only with copy-on-write or with v3 deletion vectors. **Flink upserts write equality deletes**, and Unity Catalog refuses such commits. The documented error is `Can not create a Path from a null string [ErrorCode: 2015]`, which does not explain the cause. Remember it.
# MAGIC
# MAGIC The usual design: Flink **appends** changes to a raw table, and a Databricks job merges them.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. v2 on Databricks means copy-on-write. v3 means deletion vectors.
# MAGIC 2. There is at most one deletion vector per data file.
# MAGIC 3. Deleted is not erased. Purge, wait for the retention time, then vacuum.
# MAGIC
# MAGIC **Try it yourself:** delete half of all rows in `dv_v3`. Did Databricks use deletion vectors or rewrite files?
# MAGIC
# MAGIC **Sources:** [Deletion vectors](https://docs.databricks.com/aws/en/tables/features/deletion-vectors), [Iceberg spec, row-level deletes](https://iceberg.apache.org/spec/#row-level-deletes)
# MAGIC
# MAGIC **Next:** `03_concurrency/01_conflicts_and_isolation`
