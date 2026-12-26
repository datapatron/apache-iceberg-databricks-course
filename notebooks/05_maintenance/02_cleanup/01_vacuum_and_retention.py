# Databricks notebook source
# MAGIC %md
# MAGIC # Cleanup: VACUUM and retention
# MAGIC **Goal:** know which old files exist, who deletes them, and what you lose.
# MAGIC
# MAGIC **You will learn**
# MAGIC - `VACUUM` and its dry run
# MAGIC - Expiry and orphans in Iceberg terms
# MAGIC - A complete procedure to erase personal data

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Which files are garbage?
# MAGIC **Concept.** Two kinds of files are not needed by the current version:
# MAGIC
# MAGIC | Kind | Origin | Open-source Iceberg | Databricks |
# MAGIC |---|---|---|---|
# MAGIC | **Old files** | Replaced by updates, merges, compaction | `expire_snapshots` | Predictive optimization, `VACUUM` |
# MAGIC | **Orphan files** | Left by failed jobs, never in any version | `remove_orphan_files` | `VACUUM` |
# MAGIC
# MAGIC In open-source Iceberg these are two jobs, and the second one is dangerous if its age limit is too short. On Databricks, `VACUUM` covers both, and predictive optimization runs it for you.
# MAGIC
# MAGIC The documentation says that **external engines cannot run maintenance** on managed tables. So there is only one place for cleanup.
# MAGIC
# MAGIC **What the code does.** It creates garbage: three updates of the same rows, then a compaction.

# COMMAND ----------

fresh("vac_people")
spark.sql("""CREATE TABLE vac_people (id BIGINT, email STRING, city STRING)
             USING ICEBERG CLUSTER BY (id) TBLPROPERTIES ('format-version' = '3')""")
spark.range(50000).selectExpr("id", "concat('user', id, '@example.org') AS email", "'Berlin' AS city").write.mode("append").saveAsTable("vac_people")
for city in ("Pune", "Oslo", "Lima"):
    spark.sql(f"UPDATE vac_people SET city = '{city}' WHERE id < 25000")
spark.sql("OPTIMIZE vac_people")
display(history("vac_people").select("version", "operation"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Look before you delete
# MAGIC **Concept.** `VACUUM ... DRY RUN` lists files that would be deleted, up to 1000. On this new table the list is **empty**, because nothing is older than the retention time of **7 days**. This is the correct result and not an error.

# COMMAND ----------

try_feature("VACUUM on Iceberg tables", lambda: display(spark.sql("VACUUM vac_people DRY RUN")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Run it
# MAGIC **Concept.** The command deletes files and does not create a new data version for readers. For Iceberg tables, the property `iceberg.deletedFileRetentionDuration` sets the retention, and the default is **7 days**. Set the property on the table, because the Iceberg part of the documentation does not describe a `RETAIN` clause.
# MAGIC
# MAGIC After a real cleanup, time travel to versions that need the deleted files no longer works. Here nothing is old enough, so the old version is still readable.

# COMMAND ----------

try_feature("VACUUM on Iceberg tables", lambda: display(spark.sql("VACUUM vac_people")))
first = history("vac_people").where("operation = 'WRITE'").first()["version"]
print("old version still readable:", spark.read.option("versionAsOf", first).table("vac_people").where("city = 'Berlin'").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Never do this
# MAGIC 1. **Never delete files by hand** or with a storage lifecycle rule. The metadata still points to them, and queries fail.
# MAGIC 2. **Never shorten retention below your longest job.** A running write has files that no version knows yet. They look like orphans.
# MAGIC 3. **Never use time travel as your backup.** A dropped table takes its history with it. `UNDROP TABLE` helps for a limited time only.
# MAGIC
# MAGIC ## 5. Erase personal data completely
# MAGIC **Concept.** A law such as GDPR asks for physical removal within a time limit. For one person in one table:
# MAGIC
# MAGIC | Step | Command | What is still there afterwards |
# MAGIC |---|---|---|
# MAGIC | 1 | `DELETE` | The row in the data file, hidden by a deletion vector |
# MAGIC | 2 | `REORG TABLE ... APPLY (PURGE)` | The old file, reachable by time travel |
# MAGIC | 3 | Wait 7 days | The same |
# MAGIC | 4 | `VACUUM`, or predictive optimization | Nothing in this table |
# MAGIC
# MAGIC Then think about **copies**: deep clones, downstream tables, the raw layer, exports and backups. Forgotten copies are the usual failure.
# MAGIC
# MAGIC **What the code does.** It runs steps 1 and 2 and checks the visible result.

# COMMAND ----------

spark.sql("DELETE FROM vac_people WHERE id = 7")
try_feature("REORG on Iceberg v3 tables", lambda: spark.sql("REORG TABLE vac_people APPLY (PURGE)"))
print("visible now        :", spark.table("vac_people").where("id = 7").count())
print("by time travel     :", spark.read.option("versionAsOf", first).table("vac_people").where("id = 7").count(), "(gone after the retention time and a VACUUM)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. On Databricks, one command and one automatic service replace two Iceberg procedures.
# MAGIC 2. An empty dry run on a new table is normal: the limit is 7 days.
# MAGIC 3. Erasure is delete, purge, wait, vacuum, and then check the copies.
# MAGIC
# MAGIC **Try it yourself:** write down every place where a customer's email is stored in one of your pipelines.
# MAGIC
# MAGIC **Sources:** [VACUUM](https://docs.databricks.com/aws/en/sql/language-manual/delta-vacuum), [Remove unused files](https://docs.databricks.com/aws/en/tables/operations/vacuum)
# MAGIC
# MAGIC **Next:** `03_monitoring/01_predictive_optimization_and_health`
