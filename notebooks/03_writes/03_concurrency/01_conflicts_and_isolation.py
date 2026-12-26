# Databricks notebook source
# MAGIC %md
# MAGIC # Conflicts and isolation
# MAGIC **Goal:** predict which concurrent writes fail, and design pipelines that do not conflict.
# MAGIC
# MAGIC **You will learn**
# MAGIC - Optimistic concurrency
# MAGIC - Row-level concurrency on v3 tables
# MAGIC - How to write a good retry

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Optimistic concurrency
# MAGIC **Concept.** Writers take no locks. Each writer reads a version, does its work, and checks at commit time whether someone else changed the **same data**. If not, it commits. If yes, it fails and must start again.
# MAGIC
# MAGIC **Which pairs can conflict?** This is the default behavior (`WriteSerializable`):
# MAGIC
# MAGIC | Pair | v2 table | v3 table |
# MAGIC |---|---|---|
# MAGIC | Append and append | No | No |
# MAGIC | Append and update, delete or merge | No | No |
# MAGIC | Two updates, deletes or merges | Yes, if they touch the same **file** | Only if they touch the same **row** |
# MAGIC | `OPTIMIZE` and update, delete or merge | Can conflict | No |
# MAGIC | Schema change and any write | Yes | Yes |
# MAGIC
# MAGIC The v3 column is called **row-level concurrency**. It needs deletion vectors and row tracking, which v2 does not have.

# COMMAND ----------

from concurrent.futures import ThreadPoolExecutor

fresh("conflict_accounts")
spark.sql("""CREATE TABLE conflict_accounts (id BIGINT, balance BIGINT)
             USING ICEBERG CLUSTER BY (id) TBLPROPERTIES ('format-version' = '3')""")
spark.range(100000).selectExpr("id", "100L AS balance").write.mode("append").saveAsTable("conflict_accounts")

def attempt(statement):
    try:
        spark.sql(statement)
        return "committed"
    except Exception as error:
        return "failed: " + type(error).__name__ + " " + str(error).split("\n")[0][:120]

def run_together(*statements):
    with ThreadPoolExecutor(len(statements)) as pool:
        for statement, outcome in zip(statements, pool.map(attempt, statements)):
            print(f"{statement[:70]:72} {outcome}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Different rows
# MAGIC **Concept.** Both updates change rows in the same data file, but not the same rows. On a v3 table both should commit.

# COMMAND ----------

run_together("UPDATE conflict_accounts SET balance = balance - 10 WHERE id = 1",
             "UPDATE conflict_accounts SET balance = balance + 10 WHERE id = 2")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The same row
# MAGIC **Concept.** Now both change the same row. If they really overlap, one fails with a conflict. If one finishes before the other starts, both succeed, so run the cell a few times. The balance must always match the number of commits. That is the guarantee.

# COMMAND ----------

before = spark.table("conflict_accounts").where("id = 5").first()["balance"]
run_together(*["UPDATE conflict_accounts SET balance = balance + 1 WHERE id = 5"] * 3)
print("increase:", spark.table("conflict_accounts").where("id = 5").first()["balance"] - before)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Retry the whole unit of work
# MAGIC **Concept.** After a conflict, the data that you read is old. So repeat **everything** from the read, not only the write. Three rules:
# MAGIC
# MAGIC 1. Retry only conflicts. A syntax error does not get better.
# MAGIC 2. Wait a little longer each time, with a random part, so that two jobs do not meet again.
# MAGIC 3. The work must be idempotent, or a retry after an unclear failure can apply it twice.

# COMMAND ----------

import random, time

def with_retry(work, attempts=5):
    for n in range(1, attempts + 1):
        try:
            return work()
        except Exception as error:
            conflict = any(word in str(error) for word in ("CONCURRENT", "Concurrent", "conflict"))
            if not conflict or n == attempts:
                raise
            time.sleep(random.uniform(0.5, 1.5) * n)

add_one = lambda: spark.sql("UPDATE conflict_accounts SET balance = balance + 1 WHERE id = 6")
with ThreadPoolExecutor(3) as pool:
    list(pool.map(lambda _: with_retry(add_one), range(3)))
print("balance of 6, expected 103:", spark.table("conflict_accounts").where("id = 6").first()["balance"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Isolation levels
# MAGIC **Concept.** Reads always see one consistent snapshot. The level decides how strictly **writes** are checked:
# MAGIC
# MAGIC - **`WriteSerializable`** (default): an append never blocks an update. The result can look as if the append happened later, although the history shows it earlier.
# MAGIC - **`Serializable`**: the result must match the order in the history. An append that adds rows matching the condition of a running update makes that **update** fail.
# MAGIC
# MAGIC Set it with the table property `iceberg.isolationLevel`. Keep the default unless an auditor needs strict order.
# MAGIC
# MAGIC **Different defaults:** open-source Iceberg checks deletes, updates and merges with **`serializable`** by default, and it works on files. So the same two jobs can succeed on Databricks v3 and fail in open-source Spark.

# COMMAND ----------

display(spark.sql("DESCRIBE HISTORY conflict_accounts").select("version", "operation", "isolationLevel", "readVersion").orderBy(F.desc("version")).limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Design against conflicts
# MAGIC 1. Use **v3** for tables with several writers that change rows.
# MAGIC 2. Give each writer its own key range or time range, and put this range into the `WHERE` or `ON` clause.
# MAGIC 3. Avoid complex conditions. Row-level checks do not work with subqueries, non-deterministic functions or conditions on structs, arrays and maps.
# MAGIC 4. Change schemas when no writer is active.
# MAGIC 5. If two jobs must change the same rows, run them one after the other in one workflow.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Appends do not conflict. Changes to the same data do.
# MAGIC 2. v3 checks rows, v2 checks files.
# MAGIC 3. Retry from the read, and only for conflicts.
# MAGIC
# MAGIC **Try it yourself:** create the table with `format-version` 2 and run section 2 again.
# MAGIC
# MAGIC **Sources:** [Row-level concurrency](https://docs.databricks.com/aws/en/optimizations/isolation/row-level-concurrency), [Liquid clustering, limitations](https://docs.databricks.com/aws/en/tables/clustering)
# MAGIC
# MAGIC **Next:** `02_multi_table_transactions`
