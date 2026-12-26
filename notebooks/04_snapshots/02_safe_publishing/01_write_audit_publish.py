# Databricks notebook source
# MAGIC %md
# MAGIC # Write, audit, publish
# MAGIC **Goal:** make sure that readers never see bad data, without Iceberg branches.
# MAGIC
# MAGIC **You will learn**
# MAGIC - How branches solve this in open-source Iceberg
# MAGIC - Two native patterns on Databricks
# MAGIC - How to choose between them

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The pattern, and branches in open-source Iceberg
# MAGIC **Concept.** Write new data where readers do not see it, check it, then publish it in one step. The name is **write-audit-publish** (WAP).
# MAGIC
# MAGIC In open-source Iceberg, a **branch** is the natural place. A branch is a second pointer inside the same table, so nothing is copied:
# MAGIC
# MAGIC ```sql
# MAGIC -- open-source Spark, not Databricks
# MAGIC ALTER TABLE orders CREATE BRANCH audit;
# MAGIC INSERT INTO orders.branch_audit SELECT ...;                     -- readers of main see nothing
# MAGIC SELECT count(*) FROM orders VERSION AS OF 'audit' WHERE ...;    -- check
# MAGIC CALL system.fast_forward('orders', 'main', 'audit');            -- publish
# MAGIC ```
# MAGIC
# MAGIC **Limit:** `fast_forward` works only if `main` did not move in the meantime.
# MAGIC
# MAGIC **On Databricks, branches and tags are not supported.** The next cell confirms it. After that you build the pattern with native tools.

# COMMAND ----------

fresh("wap_orders", "wap_staging", "wap_rejected")
spark.sql("""CREATE TABLE wap_orders (order_id BIGINT, amount DOUBLE, batch_id INT)
             USING ICEBERG CLUSTER BY (order_id) TBLPROPERTIES ('format-version' = '3')""")
spark.sql("INSERT INTO wap_orders VALUES (1, 10.0, 1), (2, 20.0, 1)")
expect_error(lambda: spark.sql("ALTER TABLE wap_orders CREATE BRANCH audit"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Pattern A: a staging table
# MAGIC **Concept.** Write the batch to a staging table, check it there, and publish with **one** `INSERT` or `MERGE`. This last statement is atomic, so readers see all rows or none.
# MAGIC
# MAGIC It works on every runtime and is easy to explain. The price: the batch is written twice.
# MAGIC
# MAGIC **What the code does.** It publishes a good batch and rejects a bad one. The publish step is a merge on the key, so a repeated run does not create duplicates.

# COMMAND ----------

def audit(table):
    checks = {
        "has rows": f"SELECT count(*) = 0 FROM {table}",
        "no negative amount": f"SELECT count_if(amount < 0) > 0 FROM {table}",
        "no missing key": f"SELECT count_if(order_id IS NULL) > 0 FROM {table}",
        "unique key": f"SELECT count(*) <> count(DISTINCT order_id) FROM {table}",
    }
    return [name for name, query in checks.items() if spark.sql(query).first()[0]]

def publish_with_staging(batch):
    batch.write.format("iceberg").mode("overwrite").saveAsTable("wap_staging")
    problems = audit("wap_staging")
    if problems:
        return f"rejected: {problems}"
    spark.sql("""MERGE INTO wap_orders t USING wap_staging s ON t.order_id = s.order_id
                 WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
    return "published"

columns = "order_id long, amount double, batch_id int"
print(publish_with_staging(spark.createDataFrame([(3, 30.0, 2), (4, 40.0, 2)], columns)))
print(publish_with_staging(spark.createDataFrame([(5, 50.0, 3), (6, -1.0, 3)], columns)))
display(spark.table("wap_orders").orderBy("order_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Pattern B: rows with a status that readers do not see
# MAGIC **Concept.** Write directly to the target, but mark the batch as not approved. Readers use a **view** that shows only approved batches. Publishing is one row in a small control table.
# MAGIC
# MAGIC The batch is written once, and rejecting it is a delete. The price: everybody must read through the view, so do not grant access to the table.

# COMMAND ----------

fresh("wap_approved")
spark.sql("CREATE TABLE wap_approved (batch_id INT, approved_at TIMESTAMP) USING ICEBERG")
spark.sql("INSERT INTO wap_approved VALUES (1, current_timestamp()), (2, current_timestamp())")
spark.sql("CREATE OR REPLACE VIEW wap_orders_public AS SELECT o.* FROM wap_orders o JOIN wap_approved a USING (batch_id)")

spark.sql("INSERT INTO wap_orders VALUES (7, 70.0, 4)")
print("before approval:", spark.table("wap_orders_public").where("batch_id = 4").count())
if spark.sql("SELECT count_if(amount < 0) = 0 FROM wap_orders WHERE batch_id = 4").first()[0]:
    spark.sql("INSERT INTO wap_approved VALUES (4, current_timestamp())")
print("after approval :", spark.table("wap_orders_public").where("batch_id = 4").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Choose
# MAGIC | | Staging table | Status and view | Branch (open source) |
# MAGIC |---|---|---|---|
# MAGIC | Data written | Twice | Once | Once |
# MAGIC | Readers must change | No | Yes, they use the view | No |
# MAGIC | Other engines | Work | Need support for the view | Need support for branches |
# MAGIC | Several tables at once | With `BEGIN ATOMIC` | One approval row for all tables | One table per branch |
# MAGIC
# MAGIC **My default on Databricks:** the staging table. Change it only if the batches are so large that the second write matters.
# MAGIC
# MAGIC ## 5. Test on real data
# MAGIC **Concept.** The other use of branches is a test with real data. On Databricks, use a **deep clone** in a development schema. Shallow clones are not supported for Iceberg tables. For very large tables, copy only a part with `CREATE TABLE ... AS SELECT ... WHERE`.

# COMMAND ----------

fresh("wap_orders_dev")
spark.sql("CREATE TABLE wap_orders_dev USING ICEBERG AS SELECT * FROM wap_orders WHERE order_id <= 4")
spark.sql("DELETE FROM wap_orders_dev")
print("dev rows:", spark.table("wap_orders_dev").count(), "| real rows:", spark.table("wap_orders").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. Know the branch pattern for interviews, and say clearly that managed Iceberg on Databricks does not support it.
# MAGIC 2. The native replacement is a staging table plus one atomic merge.
# MAGIC 3. For tests, use a deep clone or a partial copy.
# MAGIC
# MAGIC **Try it yourself:** put the publish step of pattern A and an insert into an audit table into one `BEGIN ATOMIC` block.
# MAGIC
# MAGIC **Next:** `03_change_data/01_change_data_feed`
