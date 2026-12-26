# Databricks notebook source
# MAGIC %md
# MAGIC # Interview questions: snapshots, change data and maintenance
# MAGIC Each answer is in the next cell. It explains open Iceberg first, because interviewers ask about the format, and then what is different **on Databricks**. Related notebooks: `04_snapshots`, `05_maintenance`

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. How does time travel work, and what limits it?
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Old snapshots stay in the metadata, and their files stay in storage. A query can name a snapshot ID, a timestamp, a branch or a tag.
# MAGIC
# MAGIC **Limit:** it works until the snapshot is expired. The default for the expiry procedure is 5 days. After that, only snapshots protected by a branch or tag remain.
# MAGIC
# MAGIC **On Databricks:** Use `VERSION AS OF` with a version number, or a timestamp. Plan on **7 days**, because removed data files are kept that long by default. The history itself shows 30 days.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. What is the difference between a branch and a tag?
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Both are named pointers to a snapshot. A **tag** is fixed. A **branch** moves with each commit to it. `main` is a branch.
# MAGIC
# MAGIC Use a tag for versions you must keep, such as a quarter end. Use a branch for work that should stay invisible until it is checked.
# MAGIC
# MAGIC **On Databricks:** Managed Iceberg has neither. Use a deep clone for versions you must keep, and a staging table for work that must stay invisible.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. Explain write-audit-publish with Iceberg.
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** 1. Create a branch and write the new batch to it. With `spark.wap.branch`, the ETL code does not change.
# MAGIC 2. Run quality checks on the branch.
# MAGIC 3. If they pass, `fast_forward` the `main` branch. If not, drop the branch.
# MAGIC
# MAGIC Readers of `main` see the batch completely or not at all.
# MAGIC
# MAGIC **Limit:** `fast_forward` works only if `main` has not moved. With several writers, you must serialize the publishing step, or cherry-pick single appends.
# MAGIC
# MAGIC **On Databricks:** Write the batch to a staging table, check it there, and publish with one `MERGE` or `INSERT`. For several tables, put the publish statements into one `BEGIN ATOMIC` block.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. Rollback in Iceberg against RESTORE in Delta: what is the difference?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** - Iceberg `rollback_to_snapshot` moves the `main` pointer back to an ancestor. No new snapshot is created.
# MAGIC - Delta `RESTORE` writes a **new commit** that makes the old state current.
# MAGIC
# MAGIC **Consequence:** in Iceberg the `history` table shows the undone snapshots as not being current ancestors. In both, the undone data stays in storage until cleanup.
# MAGIC
# MAGIC **When not to roll back:** if good commits followed the bad one. Then I repair forward with a merge from the old version.
# MAGIC
# MAGIC **On Databricks:** A managed Iceberg table uses `RESTORE`, so it behaves like Delta here and writes a new version.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. Which maintenance does an Iceberg table need, and in which order?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** 1. `rewrite_data_files`: fix small files and apply deletes
# MAGIC 2. `rewrite_manifests`: group metadata by partition
# MAGIC 3. `expire_snapshots`: remove old versions and free storage
# MAGIC 4. `remove_orphan_files`: weekly or monthly, remove leftovers of failed jobs
# MAGIC
# MAGIC The order matters, because compaction makes the old files unused, and only expiry deletes them.
# MAGIC
# MAGIC **On Databricks managed Iceberg**, predictive optimization does this work.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6. What is the difference between expire_snapshots and remove_orphan_files?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** `expire_snapshots` works from **metadata**. It deletes files that only expired snapshots used. It never sees a file that was not committed.
# MAGIC
# MAGIC `remove_orphan_files` works from **storage**. It lists the table's location and deletes files that no metadata mentions.
# MAGIC
# MAGIC The second is slower and more dangerous: the files of a job that is still running also look like orphans. So it has a default age limit of 3 days.
# MAGIC
# MAGIC **On Databricks:** `VACUUM` and predictive optimization cover both jobs. External engines are not allowed to run them on managed tables.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7. You compacted a table and storage went up. Explain.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** That is expected. Compaction writes **new** files, and older snapshots still refer to the old ones. Until those snapshots expire, both copies exist.
# MAGIC
# MAGIC Storage goes down after `expire_snapshots`. If it does not, I check three things:
# MAGIC 1. Branches or tags that hold old snapshots
# MAGIC 2. The retention settings on the table
# MAGIC 3. Object storage **versioning**, which keeps deleted objects
# MAGIC
# MAGIC **On Databricks:** The same effect after `OPTIMIZE`. Storage goes down after 7 days and the next `VACUUM`.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q8. A customer asks for erasure of their data under GDPR. What do you do on a merge-on-read table?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** A `DELETE` only hides the rows. Physical removal needs more:
# MAGIC
# MAGIC 1. `DELETE` the rows, by key.
# MAGIC 2. `rewrite_data_files` for the affected files, with a low delete threshold, so that no live file holds them.
# MAGIC 3. `expire_snapshots` for all snapshots from before the rewrite.
# MAGIC 4. Check `refs`: a tag or branch from before still holds the data.
# MAGIC 5. Check copies: backups, storage versioning, downstream tables, and the raw layer.
# MAGIC
# MAGIC I would verify it by reading the Parquet files that remain. I would also state the **deadline**: retention plus the maintenance schedule must be shorter than the legal limit.
# MAGIC
# MAGIC **On Databricks:** `DELETE`, then `REORG TABLE ... APPLY (PURGE)`, then wait 7 days, then `VACUUM`. Then check deep clones, downstream tables and the raw layer.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q9. How do you process only changed rows from an Iceberg table?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** | Method | Finds | Limit |
# MAGIC |---|---|---|
# MAGIC | Incremental read between two snapshots | Appended rows | Ignores updates and deletes without an error |
# MAGIC | `create_changelog_view` | Inserts, updates and deletes | Fails if the range contains delete files (tested with 1.12) |
# MAGIC | Row lineage in v3 | Inserted and updated rows, also with deletion vectors | Deletes are not listed |
# MAGIC
# MAGIC **My choice:** for append-only tables, the incremental read. For small copy-on-write tables, the changelog view. For merge-on-read, I would send the original CDC feed to both consumers instead of rebuilding it from the table.
# MAGIC
# MAGIC **On Databricks:** A v3 table with Databricks Runtime 19 has an **automatic change data feed** with inserts, updates and deletes, also as a stream. It is only for Databricks readers. On Runtime 18 LTS, use `_metadata.row_commit_version`, which does not show deletes.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q10. Expiry ran, and now a downstream incremental job fails. What went wrong?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** The consumer had stored a snapshot ID as its position, and expiry removed that snapshot. Iceberg does not know its consumers.
# MAGIC
# MAGIC **Recovery:** a full reload, or a comparison by key with the target, then store the new position.
# MAGIC
# MAGIC **Prevention:** retention longer than the longest acceptable outage, an alert when the consumer's lag comes near that limit, or a **tag per consumer** that protects its position and moves after each run. The tag needs a `RETAIN` limit, or a dead consumer blocks cleanup forever.
# MAGIC
# MAGIC **On Databricks:** The same problem appears when a change feed consumer stops for longer than the retention. There are no tags to protect its position.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q11. How do you monitor hundreds of Iceberg tables?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** From metadata tables only, so that it is cheap:
# MAGIC
# MAGIC - `files`: average file size, share of deleted rows
# MAGIC - `partitions`: files per partition, to find where to compact
# MAGIC - `snapshots`: number of snapshots, and commits per hour
# MAGIC - `manifests`: count
# MAGIC - `refs`: references without retention
# MAGIC
# MAGIC A daily job writes these numbers to one table, and maintenance runs only where a threshold is passed. I would alert on **trends**, such as a growing share of deleted rows, and not only on absolute values.
# MAGIC
# MAGIC **On Databricks:** Use `DESCRIBE DETAIL`, `DESCRIBE HISTORY` and `system.storage.predictive_optimization_operations_history`. The metadata tables are available only to external clients.
