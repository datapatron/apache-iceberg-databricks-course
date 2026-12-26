# Databricks notebook source
# MAGIC %md
# MAGIC # Scenario questions: design
# MAGIC **How to answer in about five minutes**
# MAGIC 1. Ask two or three questions that change the design.
# MAGIC 2. State your assumptions with numbers.
# MAGIC 3. Give the design, from ingestion to maintenance.
# MAGIC 4. Name the main risk and your answer to it.
# MAGIC
# MAGIC Each solution is in the next cell. The solutions use **managed Iceberg on Databricks**, and end with what changes on a self-managed platform. Other solutions can be right too. What counts is the reasoning.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. Design an Iceberg table for clickstream data: 2 billion events per day, analysts query by day and country, data arrives within 5 minutes.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Assumptions:** about 200 bytes per event compressed, so 400 GB per day.
# MAGIC
# MAGIC **Table:** managed Iceberg v3, `CLUSTER BY (event_ts, country)`. No partitions. Payload as `VARIANT`, and the fields that people filter on as normal columns.
# MAGIC
# MAGIC **Ingestion:** one stream with a trigger of 2 to 5 minutes. Clustering on write helps, because each commit is about 1 GB.
# MAGIC
# MAGIC **Maintenance:** predictive optimization. I check in the system table that it really runs.
# MAGIC
# MAGIC **Main risk:** late events mix old days into new files and weaken file skipping. I watch files read per query, and rely on `OPTIMIZE` to recluster them.
# MAGIC
# MAGIC **Self-managed Iceberg:** `PARTITIONED BY (days(event_ts))` with a sort order on country, hourly compaction of the current day, daily snapshot expiry and weekly orphan cleanup.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. Design a CDC pipeline from PostgreSQL into Iceberg: 50 tables, changes visible within 10 minutes, analysts read all day.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Questions first:** how many changes per table, are deletes hard, does anyone need the history? And: **why Iceberg?** If only Databricks reads the tables, Delta with `AUTO CDC` in a pipeline is less code. `AUTO CDC` does not support Iceberg targets.
# MAGIC
# MAGIC **Design**
# MAGIC 1. A connector writes changes to Kafka or to files, in order per key.
# MAGIC 2. A stream appends all changes to a **raw** Iceberg table, clustered by log position. It can be replayed.
# MAGIC 3. `foreachBatch` every 5 minutes: keep the newest change per key by **log position**, not by clock time, and `MERGE` it into the current table.
# MAGIC 4. Current table: v3, `CLUSTER BY (id)`. Deletion vectors keep the merge small.
# MAGIC 5. Mark deletes instead of removing the row, so that a late event cannot bring it back.
# MAGIC
# MAGIC **Main risk:** schema changes at the source. I allow new nullable columns automatically, and stop with an alert for type changes and drops.
# MAGIC
# MAGIC **Self-managed Iceberg:** the same design, with merge-on-read modes, `bucket(N, id)` and hourly compaction. Direct Flink upserts would write equality deletes and make reads slow.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. Two teams want to write to one table: Flink adds events and a Databricks job corrects them every hour. How do you prevent conflicts?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Appends do not conflict with each other. The correction job is the one at risk.
# MAGIC
# MAGIC **Design**
# MAGIC 1. Flink **appends** through the REST catalog. It must not use upsert mode, because Unity Catalog refuses equality deletes.
# MAGIC 2. The table is **v3**, so that the correction job gets row-level concurrency.
# MAGIC 3. The job corrects only **closed** hours, and says so in the `WHERE` clause.
# MAGIC 4. Late events go to a separate table, and the job merges them.
# MAGIC 5. Maintenance runs only in Databricks. External engines may not do it.
# MAGIC 6. A retry of the whole job as a safety net.
# MAGIC
# MAGIC **The better answer, if you may change the design:** Flink writes a raw table, and only Databricks writes the corrected one. Then each table has one writing team.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. Migrate a 200 TB Hive Parquet table to managed Iceberg with no more than 15 minutes of write downtime.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **First question:** who needs Iceberg? If the answer is "Snowflake must read it", Delta with Iceberg reads may be enough.
# MAGIC
# MAGIC **The constraint:** there is no documented in-place conversion from Parquet to managed Iceberg, so the data is copied. The copy can run for days, because old partitions do not change.
# MAGIC
# MAGIC **Plan**
# MAGIC 1. Create the target: v3 if all readers support it, with good clustering keys. A copy is the chance to fix the layout.
# MAGIC 2. Copy closed partitions in ranges, with `replaceWhere`, so that a failed range can simply run again.
# MAGIC 3. Validate each range with counts and hashes.
# MAGIC 4. **Downtime:** stop writers, copy the open partitions, validate, switch writers, then switch readers through a view.
# MAGIC 5. Keep the Hive table read-only for some weeks as the way back.
# MAGIC
# MAGIC **Main risk:** the readers. Every engine that reads the Hive table must reach the new one through Unity Catalog. I test them on a small copy first.
# MAGIC
# MAGIC **Another platform:** open-source Iceberg can do this without a copy, with `snapshot` for a test and `add_files` for the switch. If the source is already an **Iceberg** table in Glue, `REGISTER` (Beta) also avoids the copy.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. Finance needs month-end numbers that never change, and an auditor may ask for them for 7 years. The table is updated daily.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Time travel is wrong here: it covers days, not years. And managed Iceberg has no tags.
# MAGIC
# MAGIC **Design**
# MAGIC 1. After the month closes, `CREATE TABLE close_2026_01 DEEP CLONE finance.ledger`, or a `CREATE TABLE ... AS SELECT` of the needed columns.
# MAGIC 2. Remove write permissions from everybody, and transfer ownership to a service principal.
# MAGIC 3. For a real audit, also export the month to storage with **object lock**.
# MAGIC
# MAGIC **Cost:** 84 full copies in 7 years. For a large ledger, I store only the month's rows, or a table with one version column per month close.
# MAGIC
# MAGIC **Conflict to raise:** a privacy delete against 7 years of history. This needs a decision from legal. Keeping personal data out of the table avoids the problem.
# MAGIC
# MAGIC **Open-source Iceberg:** a **tag** with a retention per month end. It costs only the files that later changed.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6. Design a platform where Databricks, Snowflake and Trino use the same tables.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Principle:** one catalog owns each table, and all engines go through it.
# MAGIC
# MAGIC **Design**
# MAGIC - Unity Catalog as the owner, with managed Iceberg for tables that several engines **write**, and Delta with Iceberg reads for tables that only Databricks writes.
# MAGIC - Snowflake and Trino connect through the Iceberg REST endpoint, with credential vending. Nobody gets bucket keys.
# MAGIC - `EXTERNAL USE SCHEMA` only on schemas that are meant for sharing.
# MAGIC - Format **v2** at first. I move a table to v3 only when all its engines support it.
# MAGIC
# MAGIC **Agreements between teams**
# MAGIC - Each table has one writing team.
# MAGIC - Only Databricks runs maintenance.
# MAGIC - No engine-specific features on shared tables. A new `VARIANT` column would upgrade the table to v3.
# MAGIC
# MAGIC **Main risk:** row filters and masks do not apply automatically in an engine that reads files itself. I would share a filtered table for sensitive data.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7. Delta or managed Iceberg for a new project on Databricks: how do you decide?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** One question decides most cases: **who writes?**
# MAGIC
# MAGIC | Situation | Choice |
# MAGIC |---|---|
# MAGIC | Only Databricks writes, others may read | **Delta**, with Iceberg reads when needed |
# MAGIC | An external engine must write | **Managed Iceberg** |
# MAGIC | You need `AUTO CDC`, `CHECK` constraints, shallow clones or generated columns | **Delta** |
# MAGIC | The company wants to be able to leave the platform | **Managed Iceberg**. The table can be moved to another catalog without a rewrite. |
# MAGIC
# MAGIC **My default is Delta**, because it has the fewest limits on Databricks. I say this even in a project about Iceberg, and then name the condition that changes my mind: an external writer.
