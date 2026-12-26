# Databricks notebook source
# MAGIC %md
# MAGIC # Merge, update and delete
# MAGIC **Goal:** write a correct and efficient upsert.
# MAGIC
# MAGIC **You will learn**
# MAGIC - The parts of `MERGE`, and the two mistakes that corrupt data
# MAGIC - How to read the metrics to judge the cost
# MAGIC - How to make a merge cheaper

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. A correct upsert
# MAGIC **Concept.** `MERGE` compares a source with the target and decides per row. Two things must be right:
# MAGIC
# MAGIC 1. **One source row per key.** If several rows match one target row, the merge fails. Deduplicate first and keep the newest.
# MAGIC 2. **Old data must not win.** Batches can arrive late or run again. Compare a timestamp or a sequence number before you update.
# MAGIC
# MAGIC **What the code does.** It merges a batch with a duplicate, a late change, a delete and a new customer.

# COMMAND ----------

fresh("merge_customers")
spark.sql("""CREATE TABLE merge_customers (id BIGINT, city STRING, updated_at TIMESTAMP)
             USING ICEBERG CLUSTER BY (id) TBLPROPERTIES ('format-version' = '3')""")
spark.range(1, 100001).selectExpr("id", "'Berlin' AS city", "TIMESTAMP'2026-01-10 00:00:00' AS updated_at") \
    .write.mode("append").saveAsTable("merge_customers")

changes = spark.sql("""
SELECT * FROM VALUES
  (1L, 'Pune',    TIMESTAMP'2026-01-11 08:00:00', 'U'),
  (1L, 'Chennai', TIMESTAMP'2026-01-11 09:00:00', 'U'),   -- newest change for key 1
  (2L, 'Paris',   TIMESTAMP'2026-01-01 00:00:00', 'U'),   -- older than the table
  (3L, NULL,      TIMESTAMP'2026-01-11 10:00:00', 'D'),
  (200000L, 'Oslo', TIMESTAMP'2026-01-11 11:00:00', 'I')
AS v(id, city, updated_at, op)""")

newest = Window.partitionBy("id").orderBy(F.desc("updated_at"))
changes.withColumn("rn", F.row_number().over(newest)).where("rn = 1").drop("rn").createOrReplaceTempView("merge_batch")

spark.sql("""
MERGE INTO merge_customers t USING merge_batch s ON t.id = s.id
WHEN MATCHED AND s.op = 'D' AND s.updated_at > t.updated_at THEN DELETE
WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET city = s.city, updated_at = s.updated_at
WHEN NOT MATCHED AND s.op <> 'D' THEN INSERT (id, city, updated_at) VALUES (s.id, s.city, s.updated_at)
""")
display(spark.table("merge_customers").where("id IN (1, 2, 3, 200000)").orderBy("id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. What happens without deduplication
# MAGIC **Concept.** Two source rows match one target row, so the result would depend on chance. The engine refuses. This is good: a silent wrong result would be worse.

# COMMAND ----------

changes.createOrReplaceTempView("merge_raw")
expect_error(lambda: spark.sql("""MERGE INTO merge_customers t USING merge_raw s ON t.id = s.id
                                  WHEN MATCHED THEN UPDATE SET city = s.city"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Read the cost
# MAGIC **Concept.** The history shows the work of each merge. Important metrics:
# MAGIC
# MAGIC | Metric | Meaning |
# MAGIC |---|---|
# MAGIC | `numTargetRowsUpdated`, `...Deleted`, `...Inserted` | The logical change |
# MAGIC | `numTargetRowsCopied` | Unchanged rows that were **rewritten**. High means copy-on-write cost. |
# MAGIC | `numTargetFilesRemoved`, `numTargetFilesAdded` | Files touched |
# MAGIC | `numTargetDeletionVectorsAdded` | Files that got a bitmap instead of a rewrite |

# COMMAND ----------

merge = spark.sql("DESCRIBE HISTORY merge_customers").where("operation = 'MERGE'").orderBy(F.desc("version")).first()
for name, value in sorted(merge["operationMetrics"].items()):
    print(f"{name:40} {value}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Make a merge cheaper
# MAGIC **Concept.** A merge has two phases: **find** the matching files, then **write** the change. On large tables the search is often the expensive part.
# MAGIC
# MAGIC 1. **Cluster by the merge key**, so that the keys of a batch are in few files.
# MAGIC 2. **Add a range condition on the target.** The engine can then skip files. This is safe only if every matching row lies in the range.
# MAGIC 3. **Leave out unchanged rows** with a condition in the `MATCHED` branch.
# MAGIC 4. **Keep the source small.** Filter and select columns before the merge.
# MAGIC
# MAGIC **What the code does.** It limits the target to the key range of the batch.

# COMMAND ----------

low, high = spark.table("merge_batch").agg(F.min("id"), F.max("id")).first()
spark.sql(f"""
MERGE INTO merge_customers t USING merge_batch s
ON t.id = s.id AND t.id BETWEEN {low} AND {high}
WHEN MATCHED AND s.updated_at > t.updated_at AND s.city IS DISTINCT FROM t.city THEN UPDATE SET city = s.city, updated_at = s.updated_at
""")
print("key range of the batch:", low, "to", high)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Synchronize with a full extract
# MAGIC **Concept.** If the source delivers **all** rows and not only changes, rows that are missing in the source must be deleted. `WHEN NOT MATCHED BY SOURCE` does this in the same commit.
# MAGIC
# MAGIC **Trap:** without a condition, an incomplete extract deletes your table. Limit the scope, and stop if the extract is much smaller than expected.

# COMMAND ----------

extract = spark.table("merge_customers").where("id <= 10 AND id <> 7")
extract.createOrReplaceTempView("merge_extract")
spark.sql("""MERGE INTO merge_customers t USING merge_extract s ON t.id = s.id
             WHEN NOT MATCHED BY SOURCE AND t.id <= 10 THEN DELETE""")
display(spark.table("merge_customers").where("id <= 10").select("id").orderBy("id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Compared with open-source Iceberg
# MAGIC There you choose copy-on-write or merge-on-read with `write.merge.mode`, `write.update.mode` and `write.delete.mode`, and the default is copy-on-write. On Databricks the **format version** decides: v3 tables have deletion vectors on by default, and v2 tables cannot have them.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Deduplicate the source and compare timestamps. Every time.
# MAGIC 2. `numTargetRowsCopied` against changed rows shows the write amplification.
# MAGIC 3. Clustering on the key and a range condition reduce the search.
# MAGIC
# MAGIC **Try it yourself:** run the merge of section 1 again. Which metrics are zero now, and why is that good?
# MAGIC
# MAGIC **Next:** `02_row_level_deletes/01_deletion_vectors`
