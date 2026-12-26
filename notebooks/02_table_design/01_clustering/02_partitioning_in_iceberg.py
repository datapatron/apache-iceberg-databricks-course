# Databricks notebook source
# MAGIC %md
# MAGIC # Partitioning in Iceberg, and why Databricks does it differently
# MAGIC **Goal:** explain hidden partitioning and partition evolution, and know what Unity Catalog does with a partition definition.
# MAGIC
# MAGIC These are the most asked Iceberg topics in interviews. Databricks does not offer them in SQL, so sections 1 and 2 are concepts, and the code shows the native way.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Hidden partitioning in open-source Iceberg
# MAGIC **Concept.** In Hive you create an extra column such as `event_date`, and every reader must filter on it. If someone filters on `event_ts` only, the whole table is scanned.
# MAGIC
# MAGIC Iceberg stores the **rule** instead of a column:
# MAGIC
# MAGIC ```sql
# MAGIC -- open-source Spark, not Databricks
# MAGIC CREATE TABLE events (id BIGINT, event_ts TIMESTAMP) USING iceberg PARTITIONED BY (days(event_ts));
# MAGIC SELECT * FROM events WHERE event_ts >= '2026-01-03';   -- skips partitions, no extra filter needed
# MAGIC ```
# MAGIC
# MAGIC The transforms are `identity`, `years`, `months`, `days`, `hours`, `bucket(N, col)` and `truncate(W, col)`.
# MAGIC
# MAGIC **Why it matters:** writers cannot compute a wrong partition value, and readers cannot forget a filter.
# MAGIC
# MAGIC ## 2. Partition evolution in open-source Iceberg
# MAGIC **Concept.** The rule can change:
# MAGIC
# MAGIC ```sql
# MAGIC -- open-source Spark, not Databricks
# MAGIC ALTER TABLE events REPLACE PARTITION FIELD days(event_ts) WITH hours(event_ts);
# MAGIC ```
# MAGIC
# MAGIC Old files keep the old rule and new files use the new one. Each file remembers its **partition spec ID**, and the planner converts the filter for each spec. Nothing is rewritten.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. What Databricks does instead
# MAGIC **Concept.** On managed Iceberg tables, Unity Catalog supports only liquid clustering. The documentation describes these rules:
# MAGIC
# MAGIC | You do | Result |
# MAGIC |---|---|
# MAGIC | `CLUSTER BY (c)` in Databricks | Liquid clustering on `c` |
# MAGIC | `PARTITIONED BY (c)` | `c` is interpreted as a **clustering key** |
# MAGIC | `PARTITIONED BY (days(ts))` in Databricks | Not supported |
# MAGIC | `bucket(c, 10)` from an external engine | The expression is dropped, and `c` becomes a clustering key |
# MAGIC | `ADD PARTITION FIELD` from an external engine | Changes the clustering keys |
# MAGIC
# MAGIC **What the code does.** It creates a table with `PARTITIONED BY` and shows what Databricks stored.

# COMMAND ----------

fresh("part_plain", "part_days")
try_feature("a runtime that maps PARTITIONED BY to clustering", lambda: spark.sql(
    "CREATE TABLE part_plain (id BIGINT, country STRING) USING ICEBERG PARTITIONED BY (country) TBLPROPERTIES ('format-version' = '3')"))
if spark.catalog.tableExists("part_plain"):
    display(spark.sql("DESCRIBE DETAIL part_plain").select("format", "partitionColumns", "clusteringColumns"))

# COMMAND ----------

# MAGIC %md
# MAGIC **What the code does.** It tries an expression transform. The documentation says that this is not supported.

# COMMAND ----------

expect_error(lambda: spark.sql(
    "CREATE TABLE part_days (id BIGINT, event_ts TIMESTAMP) USING ICEBERG PARTITIONED BY (days(event_ts))"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. The native answer for time-based data
# MAGIC **Concept.** Cluster by the **timestamp itself**. You do not need a date column, and readers filter on the real column. So you keep the main benefit of hidden partitioning: nobody has to know a second column.
# MAGIC
# MAGIC **What the code does.** It loads eight days of events, one commit per day, and counts the files for a filter on one day.

# COMMAND ----------

fresh("part_events")
spark.sql("""CREATE TABLE part_events (event_id BIGINT, event_ts TIMESTAMP, country STRING)
             USING ICEBERG CLUSTER BY (event_ts) TBLPROPERTIES ('format-version' = '3')""")
for day in range(8):
    spark.range(day * 5000, (day + 1) * 5000).selectExpr(
        "id AS event_id", f"TIMESTAMP'2026-01-0{day + 1} 00:00:00' + make_dt_interval(0, 0, CAST(id % 5000 AS INT)) AS event_ts",
        "elt(CAST(id % 3 AS INT) + 1, 'DE', 'IN', 'US') AS country").write.mode("append").saveAsTable("part_events")
print("one day, must read, total:", candidate_files("part_events", "event_ts", "2026-01-03 00:00:00", "2026-01-03 23:59:59"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. What you gain and what you lose
# MAGIC | | Partitions (open source) | Liquid clustering (Databricks) |
# MAGIC |---|---|---|
# MAGIC | Wrong choice | Many small files, or partitions that are too big | Corrected later by changing keys |
# MAGIC | High-cardinality column | Only with `bucket` | Directly |
# MAGIC | Delete a whole day | Drops files, metadata only | Drops files that contain only that day. Other files get deletion vectors. |
# MAGIC | Isolation of writers | By partition | Row-level concurrency on v3 tables |
# MAGIC | Join without a shuffle on buckets | Possible | Not available |
# MAGIC
# MAGIC **What the code does.** It deletes one day. Look at the metrics: how many files were removed, and how many got a deletion vector?

# COMMAND ----------

spark.sql("DELETE FROM part_events WHERE event_ts >= '2026-01-01' AND event_ts < '2026-01-02'")
display(history("part_events").orderBy(F.desc("version")).limit(1).select("operation", "operationMetrics"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. Hidden partitioning stores a rule, not a column. Partition evolution changes the rule without a rewrite.
# MAGIC 2. Managed Iceberg on Databricks turns partitions into clustering keys and does not support transforms.
# MAGIC 3. For time data on Databricks: `CLUSTER BY (event_ts)`.
# MAGIC
# MAGIC **Interview line:** "In open-source Iceberg I would use `days(event_ts)`. On Databricks managed Iceberg I use `CLUSTER BY (event_ts)`, because expression transforms are not supported there and clustering keys can change later."
# MAGIC
# MAGIC **Sources:** [Iceberg in Databricks, limitations](https://docs.databricks.com/aws/en/iceberg/), [Iceberg partitioning](https://iceberg.apache.org/docs/latest/partitioning/)
# MAGIC
# MAGIC **Next:** `02_schema/01_schema_evolution`
