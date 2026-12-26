# Databricks notebook source
# MAGIC %md
# MAGIC # Capstone: a CDC pipeline on managed Iceberg
# MAGIC **Goal:** combine the topics of this course in one small, complete pipeline.
# MAGIC
# MAGIC **The case.** An order system sends change events as JSON files. Analysts need the current state, bad events must not reach them, and customers can ask for erasure.
# MAGIC
# MAGIC | Layer | Table | Design |
# MAGIC |---|---|---|
# MAGIC | Landing | JSON files in a volume | Written by the source system |
# MAGIC | Raw | `cap_raw` | Append-only, all events, can be replayed |
# MAGIC | Rejected | `cap_rejected` | Events that failed a check |
# MAGIC | Current | `cap_orders` | One row per order, v3, clustered by key |
# MAGIC | Report | `cap_revenue` | Small aggregate for analysts |
# MAGIC
# MAGIC **Decisions to defend in an interview**
# MAGIC - **Raw plus merge.** If a rule was wrong, you replay the raw table.
# MAGIC - **v3 for the current table.** Each batch changes few rows in many files, so deletion vectors avoid rewrites.
# MAGIC - **Order by `lsn`**, the log position of the source, and not by clock time. Clocks are not reliable.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Tables and a test source
# MAGIC **What the code does.** It creates the tables and a function that plays the source system. Each call writes one JSON file with change events.

# COMMAND ----------

landing, checkpoint = f"{FILES}/cap_landing", f"{FILES}/cap_checkpoint"
clear_folder(landing, checkpoint)
fresh("cap_raw", "cap_rejected", "cap_orders", "cap_revenue")

EVENT = "order_id BIGINT, customer_id BIGINT, amount DOUBLE, op STRING, lsn BIGINT"
spark.sql(f"CREATE TABLE cap_raw ({EVENT}, source_file STRING, loaded_at TIMESTAMP) USING ICEBERG CLUSTER BY (lsn) TBLPROPERTIES ('format-version' = '3')")
spark.sql(f"CREATE TABLE cap_rejected ({EVENT}, reason STRING) USING ICEBERG TBLPROPERTIES ('format-version' = '3')")
spark.sql("""CREATE TABLE cap_orders (order_id BIGINT, customer_id BIGINT, amount DOUBLE, is_deleted BOOLEAN, lsn BIGINT)
             USING ICEBERG CLUSTER BY (order_id) TBLPROPERTIES ('format-version' = '3')""")

def send(events):
    spark.createDataFrame(events, EVENT).coalesce(1).write.mode("append").json(landing)

send([(i, i % 10, float(i), "I", i) for i in range(1, 1001)])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The batch logic
# MAGIC **Concept.** One function handles each micro-batch. `foreachBatch` can deliver a batch twice, so **every** write in it must be safe to repeat:
# MAGIC
# MAGIC 1. **Raw and rejected:** a merge that inserts only unknown `lsn` values.
# MAGIC 2. **Current:** keep the newest event per order, and update only if its `lsn` is higher.
# MAGIC
# MAGIC **Why deletes are marked and not executed.** If a delete removed the row, an **older** event that arrives late would insert the order again. With `is_deleted` and `lsn`, the table remembers that the order is gone. Readers use a view without these rows.

# COMMAND ----------

def process(batch, batch_id):
    session = batch.sparkSession
    checked = batch.withColumn("reason", F.when(F.col("order_id").isNull(), "missing key")
                                          .when(F.col("amount") < 0, "negative amount")
                                          .when(~F.col("op").isin("I", "U", "D"), "unknown operation"))
    checked.createOrReplaceTempView("cap_batch")
    session.sql("""MERGE INTO cap_raw t USING cap_batch s ON t.lsn = s.lsn
                   WHEN NOT MATCHED THEN INSERT (order_id, customer_id, amount, op, lsn, source_file, loaded_at)
                   VALUES (s.order_id, s.customer_id, s.amount, s.op, s.lsn, s.source_file, current_timestamp())""")
    session.sql("""MERGE INTO cap_rejected t USING (SELECT * FROM cap_batch WHERE reason IS NOT NULL) s ON t.lsn = s.lsn
                   WHEN NOT MATCHED THEN INSERT (order_id, customer_id, amount, op, lsn, reason)
                   VALUES (s.order_id, s.customer_id, s.amount, s.op, s.lsn, s.reason)""")

    newest = Window.partitionBy("order_id").orderBy(F.desc("lsn"))
    (checked.where("reason IS NULL").withColumn("rn", F.row_number().over(newest)).where("rn = 1")
        .createOrReplaceTempView("cap_newest"))
    session.sql("""MERGE INTO cap_orders t USING cap_newest s ON t.order_id = s.order_id
                   WHEN MATCHED AND s.lsn > t.lsn AND s.op = 'D' THEN UPDATE SET is_deleted = true, lsn = s.lsn
                   WHEN MATCHED AND s.lsn > t.lsn THEN UPDATE SET customer_id = s.customer_id, amount = s.amount, is_deleted = false, lsn = s.lsn
                   WHEN NOT MATCHED THEN INSERT (order_id, customer_id, amount, is_deleted, lsn)
                   VALUES (s.order_id, s.customer_id, s.amount, s.op = 'D', s.lsn)""")

def run_pipeline():
    (spark.readStream.format("cloudFiles").option("cloudFiles.format", "json").schema(EVENT).load(landing)
        .select("*", F.col("_metadata.file_name").alias("source_file"))
        .writeStream.option("checkpointLocation", checkpoint).trigger(availableNow=True)
        .foreachBatch(process).start().awaitTermination())
    return {t: spark.table(t).count() for t in ("cap_raw", "cap_rejected", "cap_orders")}

print(run_pipeline())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Difficult events
# MAGIC **Concept.** Real feeds are not clean. This batch contains two changes of one order, a delete, a **late** event for the deleted order, and two bad events.
# MAGIC
# MAGIC **Expected:** order 1 has amount 111, order 2 is deleted and stays deleted, and the bad events are in `cap_rejected`.

# COMMAND ----------

send([(1, 1, 100.0, "U", 2001), (1, 1, 111.0, "U", 2003), (2, 2, None, "D", 2004), (3, 3, -5.0, "U", 2005), (None, 1, 1.0, "I", 2006)])
print(run_pipeline())
send([(2, 2, 22.0, "U", 1999)])          # older than the delete
print(run_pipeline())

spark.sql("CREATE OR REPLACE VIEW cap_orders_active AS SELECT order_id, customer_id, amount FROM cap_orders WHERE NOT is_deleted")
display(spark.table("cap_orders").where("order_id <= 3").orderBy("order_id"))
display(spark.table("cap_rejected"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Prove that a repeated run is safe
# MAGIC **Concept.** The worst case is a lost checkpoint: the stream reads all files again. If the design is right, no table changes.

# COMMAND ----------

before = {t: spark.table(t).agg(F.count("*"), F.sum(F.xxhash64("order_id", "amount", "lsn").cast("decimal(38,0)"))).first() for t in ("cap_raw", "cap_orders")}
clear_folder(checkpoint)
run_pipeline()
after = {t: spark.table(t).agg(F.count("*"), F.sum(F.xxhash64("order_id", "amount", "lsn").cast("decimal(38,0)"))).first() for t in ("cap_raw", "cap_orders")}
print("unchanged after a complete replay:", before == after)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Publish the report
# MAGIC **Concept.** The report table is replaced in one atomic commit, after a check. Readers see the old or the new report, and never an empty table.

# COMMAND ----------

report = spark.table("cap_orders_active").groupBy("customer_id").agg(F.count("*").alias("orders"), F.sum("amount").alias("revenue"))
report.createOrReplaceTempView("cap_report")
total_ok = spark.sql("SELECT (SELECT sum(revenue) FROM cap_report) = (SELECT sum(amount) FROM cap_orders_active)").first()[0]
if total_ok:
    spark.sql("CREATE OR REPLACE TABLE cap_revenue USING ICEBERG TBLPROPERTIES ('format-version' = '3') AS SELECT * FROM cap_report")
display(spark.table("cap_revenue").orderBy("customer_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Check cost and layout
# MAGIC **Concept.** The merge metrics show whether deletion vectors work. `numTargetRowsCopied` should be small compared with the size of the table. Then compact once, as predictive optimization would do.

# COMMAND ----------

display(history("cap_orders").where("operation = 'MERGE'").select(
    "version", *[F.col("operationMetrics")[m].cast("long").alias(m) for m in ("numTargetRowsUpdated", "numTargetRowsInserted", "numTargetRowsCopied", "numTargetDeletionVectorsAdded")]))
spark.sql("OPTIMIZE cap_orders")
display(detail("cap_orders"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Erase a customer
# MAGIC **Concept.** Customer 7 asks for erasure. The rows must leave **all** tables, also raw and rejected. That is the price of keeping a raw layer.
# MAGIC
# MAGIC The landing files contain the data too. In production, give them a short lifetime.
# MAGIC
# MAGIC **What the code does.** It deletes the rows and purges the files. Physical removal is complete after the 7 days of retention and the next `VACUUM`.

# COMMAND ----------

for name in ("cap_raw", "cap_rejected", "cap_orders", "cap_revenue"):
    spark.sql(f"DELETE FROM {name} WHERE customer_id = 7")
    try_feature("REORG on Iceberg v3 tables", lambda: spark.sql(f"REORG TABLE {name} APPLY (PURGE)"))
print({t: spark.table(t).where("customer_id = 7").count() for t in ("cap_raw", "cap_rejected", "cap_orders", "cap_revenue")})

# COMMAND ----------

# MAGIC %md
# MAGIC **A trap in this design.** If someone now replays the landing files, the customer comes back. Keep a list of erased customers and filter it in `process`.
# MAGIC
# MAGIC ## 8. How to present this project
# MAGIC Prepare a five-minute version:
# MAGIC 1. **Problem:** late, duplicate and bad events, and a legal duty to erase.
# MAGIC 2. **Design:** raw, current, report. One sentence for each decision.
# MAGIC 3. **Proof:** the replay test in section 4.
# MAGIC 4. **Cost:** the merge metrics in section 6.
# MAGIC 5. **Limits:** marked deletes stay in the table, and someone must clean them later. Clustering by key makes queries by time slower.
# MAGIC
# MAGIC **Be honest about scale.** This was a learning project with small data. Say how you would test it at real size.
# MAGIC
# MAGIC **Extensions**
# MAGIC - Add the list of erased customers.
# MAGIC - Feed the report from the change data feed (Databricks Runtime 19) and not from the full table.
# MAGIC - Write the current table and the report in one `BEGIN ATOMIC` block.
# MAGIC
# MAGIC **Next:** `10_interview_questions`
