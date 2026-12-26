# Databricks notebook source
# MAGIC %md
# MAGIC # Reading only what changed
# MAGIC **Goal:** build an incremental consumer on a managed Iceberg table.
# MAGIC
# MAGIC **You will learn**
# MAGIC - Automatic change data feed on v3 tables
# MAGIC - Row lineage, and how to use it without the change feed
# MAGIC - How to store the position of a consumer

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Where changes come from
# MAGIC **Concept.** Three sources can tell you what changed:
# MAGIC
# MAGIC | Source | Finds | Needs |
# MAGIC |---|---|---|
# MAGIC | **Automatic change data feed** | Inserts, updates (before and after), deletes | Iceberg v3, Databricks Runtime **19** or later |
# MAGIC | **Row lineage columns** | Inserted and updated rows, **not** deletes | Iceberg v3, Databricks Runtime 18 LTS or later |
# MAGIC | **Comparison of two versions** | Everything | Any version. Reads both versions completely. |
# MAGIC
# MAGIC The change data feed is a feature of **Databricks readers**. It is not part of the Iceberg specification, so Trino or Flink cannot use it. The older change data feed with `enableChangeDataFeed` exists only for Delta.
# MAGIC
# MAGIC **What the code does.** It creates a v3 table with an insert, an update, a delete and another insert.

# COMMAND ----------

fresh("cdf_orders", "cdf_target", "cdf_position")
spark.sql("""CREATE TABLE cdf_orders (id BIGINT, status STRING, amount DOUBLE)
             USING ICEBERG CLUSTER BY (id) TBLPROPERTIES ('format-version' = '3')""")
spark.sql("INSERT INTO cdf_orders VALUES (1, 'NEW', 10.0), (2, 'NEW', 20.0), (3, 'NEW', 30.0)")
start = current_version("cdf_orders")
spark.sql("UPDATE cdf_orders SET status = 'PAID' WHERE id = 1")
spark.sql("DELETE FROM cdf_orders WHERE id = 2")
spark.sql("INSERT INTO cdf_orders VALUES (4, 'NEW', 40.0)")
display(history("cdf_orders").select("version", "operation"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Read the change data feed
# MAGIC **Concept.** No setup is needed on a v3 table. You give a start version, and it is **inclusive**. So a consumer that finished version 5 starts at 6.
# MAGIC
# MAGIC `_change_type` is `insert`, `delete`, `update_preimage` or `update_postimage`.

# COMMAND ----------

def changes_since(table, version):
    return spark.read.option("readChangeFeed", "true").option("startingVersion", version).table(table)

try_feature("Databricks Runtime 19 or later (automatic change data feed)", lambda: display(
    changes_since("cdf_orders", start + 1).orderBy("_commit_version", "id")))

# COMMAND ----------

# MAGIC %md
# MAGIC **The same in SQL** uses the function `table_changes`.

# COMMAND ----------

try_feature("Databricks Runtime 19 or later (automatic change data feed)", lambda: display(
    spark.sql(f"SELECT * FROM table_changes('cdf_orders', {start + 1}) WHERE _change_type <> 'update_preimage'")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Row lineage
# MAGIC **Concept.** In v3, every row has a permanent ID and the version of its last change. The specification calls them `_row_id` and `_last_updated_sequence_number`. Databricks shows them as:
# MAGIC
# MAGIC - `_metadata.row_id`
# MAGIC - `_metadata.row_commit_version`
# MAGIC
# MAGIC An update keeps the row ID and raises the commit version. Compaction changes neither. So "all rows with a commit version above my position" gives you inserted and updated rows. Deleted rows are gone and cannot be listed.

# COMMAND ----------

lineage = spark.table("cdf_orders").select("*", F.col("_metadata.row_id").alias("row_id"), F.col("_metadata.row_commit_version").alias("commit_version"))
display(lineage.orderBy("id"))
display(lineage.where(F.col("commit_version") > start).orderBy("id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. A consumer with a stored position
# MAGIC **Concept.** A batch consumer needs a place for its position. Rules:
# MAGIC
# MAGIC 1. Fix the **end version** at the start of the run. New commits belong to the next run.
# MAGIC 2. Write the target first, then the position. If the job fails in between, it repeats the range, and the merge must accept this.
# MAGIC 3. For several changes of one key, keep only the newest.
# MAGIC
# MAGIC **What the code does.** It uses the change data feed if the runtime has it, and otherwise compares two versions. Both ways return upserts and deletes.

# COMMAND ----------

spark.sql("CREATE TABLE cdf_target (id BIGINT, status STRING, amount DOUBLE) USING ICEBERG TBLPROPERTIES ('format-version' = '3')")
spark.sql("CREATE TABLE cdf_position (consumer STRING, version BIGINT) USING ICEBERG")

def has_change_feed(table):
    try:
        spark.read.option("readChangeFeed", "true").option("startingVersion", current_version(table)).table(table).limit(1).collect()
        return True
    except Exception:
        return False

def net_changes(table, start, end):
    if has_change_feed(table):
        feed = (spark.read.option("readChangeFeed", "true").option("startingVersion", start + 1).option("endingVersion", end)
                .table(table).where("_change_type <> 'update_preimage'"))
        newest = Window.partitionBy("id").orderBy(F.desc("_commit_version"), F.when(F.col("_change_type") == "delete", 1).otherwise(0))
        return (feed.withColumn("rn", F.row_number().over(newest)).where("rn = 1")
                .withColumn("deleted", F.col("_change_type") == "delete").select("id", "status", "amount", "deleted"))
    new, old = (spark.read.option("versionAsOf", v).table(table) for v in (end, start))
    return (new.exceptAll(old).withColumn("deleted", F.lit(False))
            .unionByName(old.join(new, "id", "left_anti").withColumn("deleted", F.lit(True))))

def consume():
    end = current_version("cdf_orders")
    row = spark.table("cdf_position").where("consumer = 'demo'").first()
    if row is None:
        spark.read.option("versionAsOf", end).table("cdf_orders").withColumn("deleted", F.lit(False)).createOrReplaceTempView("cdf_batch")
    elif row["version"] == end:
        return "nothing new"
    else:
        net_changes("cdf_orders", row["version"], end).createOrReplaceTempView("cdf_batch")
    spark.sql("""MERGE INTO cdf_target t USING cdf_batch s ON t.id = s.id
                 WHEN MATCHED AND s.deleted THEN DELETE
                 WHEN MATCHED THEN UPDATE SET status = s.status, amount = s.amount
                 WHEN NOT MATCHED AND NOT s.deleted THEN INSERT (id, status, amount) VALUES (s.id, s.status, s.amount)""")
    spark.sql(f"""MERGE INTO cdf_position t USING (SELECT 'demo' AS consumer, {end}L AS version) s ON t.consumer = s.consumer
                  WHEN MATCHED THEN UPDATE SET version = s.version WHEN NOT MATCHED THEN INSERT *""")
    return f"processed up to version {end}"

print("change data feed available:", has_change_feed("cdf_orders"))
print(consume())
spark.sql("UPDATE cdf_orders SET status = 'SHIPPED' WHERE id = 1")
spark.sql("DELETE FROM cdf_orders WHERE id = 3")
print(consume())
print(consume())
same = spark.table("cdf_target").exceptAll(spark.table("cdf_orders")).count() + spark.table("cdf_orders").exceptAll(spark.table("cdf_target")).count()
display(spark.table("cdf_target").orderBy("id"))
print("different rows:", same)

# COMMAND ----------

# MAGIC %md
# MAGIC **In production, use a stream** with `readChangeFeed`. The checkpoint then stores the position for you.
# MAGIC
# MAGIC ## 5. The limits
# MAGIC - **Retention:** changes are readable only as long as their versions. If the consumer stops for more than 7 days, plan a full reload.
# MAGIC - **Schema changes:** one query cannot cover a rename, a drop or a type change. Split the range before and after it.
# MAGIC - **Row filters and column masks** on the table block the change data feed.
# MAGIC - **Transactions:** if a table was changed in a multi-statement transaction, the feed does not support it.
# MAGIC
# MAGIC ## 6. Compared with open-source Iceberg
# MAGIC There are three tools: incremental reads between two snapshots, which return **appends only**, the procedure `create_changelog_view`, and row lineage in v3. None of them is a full match for Delta's change data feed. This is a good comparison question.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. On v3 with Databricks Runtime 19, the change data feed works without setup.
# MAGIC 2. Row lineage finds changed rows, but not deleted ones.
# MAGIC 3. Fix the end version, write the target before the position, and keep merges idempotent.
# MAGIC
# MAGIC **Try it yourself:** run `OPTIMIZE cdf_orders` and read the change feed again. Compaction must not appear as a change.
# MAGIC
# MAGIC **Source:** [Change data feed](https://docs.databricks.com/aws/en/tables/features/change-data-feed), [Row tracking](https://docs.databricks.com/aws/en/tables/features/row-tracking)
# MAGIC
# MAGIC **Next:** `05_maintenance/01_compaction/01_optimize`
