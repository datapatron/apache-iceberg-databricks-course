# Databricks notebook source
# MAGIC %md
# MAGIC # Transactions over several tables
# MAGIC **Goal:** change several Iceberg tables in one atomic step.
# MAGIC
# MAGIC **You will learn**
# MAGIC - `BEGIN ATOMIC ... END`
# MAGIC - What the tables need for it
# MAGIC - What you can do without it

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The problem
# MAGIC **Concept.** Iceberg guarantees atomicity for **one table**. If a job changes `accounts` and then fails before it writes `audit_log`, the two tables disagree.
# MAGIC
# MAGIC Open-source Iceberg has an API for commits over several tables in the REST specification, but Spark SQL has no statement for it. Databricks offers **multi-statement transactions** for managed Delta and managed Iceberg tables.
# MAGIC
# MAGIC **Requirements** from the documentation:
# MAGIC - All written tables are Unity Catalog managed tables with **catalog commits** enabled
# MAGIC - Databricks Runtime **18.0** or later, serverless, or a SQL warehouse
# MAGIC
# MAGIC **What the code does.** It creates two tables and tries to turn on catalog commits. The documentation shows the property with the `delta.` prefix and says that the feature applies to managed Delta and Iceberg tables. It has no separate Iceberg example, so the step is allowed to fail.

# COMMAND ----------

fresh("tx_accounts", "tx_audit")
spark.sql("CREATE TABLE tx_accounts (id INT, balance INT) USING ICEBERG TBLPROPERTIES ('format-version' = '3')")
spark.sql("CREATE TABLE tx_audit (from_id INT, to_id INT, amount INT, at TIMESTAMP) USING ICEBERG TBLPROPERTIES ('format-version' = '3')")
spark.sql("INSERT INTO tx_accounts VALUES (1, 100), (2, 100)")

for table in ("tx_accounts", "tx_audit"):
    try_feature("Databricks Runtime 18.0 or later (catalog commits)", lambda: spark.sql(
        f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.feature.catalogManaged' = 'supported')"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. A transfer in one transaction
# MAGIC **Concept.** All statements between `BEGIN ATOMIC` and `END` succeed together or not at all. In a notebook you send the whole block as **one** string.

# COMMAND ----------

def transfer(amount):
    spark.sql(f"""
    BEGIN ATOMIC
      UPDATE tx_accounts SET balance = balance - {amount} WHERE id = 1;
      UPDATE tx_accounts SET balance = balance + {amount} WHERE id = 2;
      INSERT INTO tx_audit VALUES (1, 2, {amount}, current_timestamp());
    END""")

try_feature("catalog commits on both tables", lambda: transfer(30))
display(spark.table("tx_accounts").orderBy("id"))
display(spark.table("tx_audit"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. A failure in the middle
# MAGIC **Concept.** The second statement raises an error. After that, the first statement must not be visible.

# COMMAND ----------

def broken_transfer():
    spark.sql("""
    BEGIN ATOMIC
      UPDATE tx_accounts SET balance = balance - 50 WHERE id = 1;
      INSERT INTO tx_audit SELECT 1, 2, CAST(raise_error('payment service is down') AS INT), current_timestamp();
    END""")

balance = spark.table("tx_accounts").where("id = 1").first()["balance"]
expect_error(broken_transfer)
print("balance unchanged:", spark.table("tx_accounts").where("id = 1").first()["balance"] == balance)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Limits to remember
# MAGIC - No DDL inside a transaction. Create and alter tables before it.
# MAGIC - No time travel inside a transaction.
# MAGIC - At most 100 tables, and a transaction ends after 48 hours.
# MAGIC - If a source table was changed in a transaction, automatic change data feed does not support it.
# MAGIC - The interactive form (`BEGIN TRANSACTION`, `COMMIT`, `ROLLBACK`) works only on SQL warehouses.
# MAGIC
# MAGIC ## 5. Without transactions
# MAGIC **Concept.** Many platforms do not have this feature, so know the classic design: make each step **idempotent**, and write the table that readers look at **last**.
# MAGIC
# MAGIC 1. Write the detail tables, with a batch ID.
# MAGIC 2. Write one row to a control table: "batch 42 is complete".
# MAGIC 3. Readers join with the control table and see only complete batches.
# MAGIC
# MAGIC A failure between the steps leaves invisible rows, and the next run replaces them.

# COMMAND ----------

fresh("tx_batches", "tx_lines")
spark.sql("CREATE TABLE tx_batches (batch_id INT) USING ICEBERG")
spark.sql("CREATE TABLE tx_lines (batch_id INT, line INT) USING ICEBERG")
spark.sql("INSERT INTO tx_lines VALUES (1, 10), (1, 11)")
spark.sql("INSERT INTO tx_batches VALUES (1)")
spark.sql("INSERT INTO tx_lines VALUES (2, 20)")      # batch 2 is not complete yet
display(spark.sql("SELECT l.* FROM tx_lines l JOIN tx_batches b USING (batch_id)"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. Iceberg itself is atomic per table. Databricks adds transactions over several managed tables.
# MAGIC 2. The tables need catalog commits.
# MAGIC 3. The portable alternative is idempotent steps and a control table that is written last.
# MAGIC
# MAGIC **Sources:** [Transactions](https://docs.databricks.com/aws/en/transactions/), [Catalog commits](https://docs.databricks.com/aws/en/tables/features/catalog-commits)
# MAGIC
# MAGIC **Next:** `04_streaming/01_structured_streaming`
