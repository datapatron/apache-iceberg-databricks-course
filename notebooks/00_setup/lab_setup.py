# Databricks notebook source
# MAGIC %md
# MAGIC # Course setup (run by the other notebooks through `%run`)
# MAGIC
# MAGIC **You do not need to run this notebook directly.** The other notebooks call it in their first cell.
# MAGIC
# MAGIC It installs nothing and starts no server. All tables in this course are **Unity Catalog managed Iceberg tables**, created with `USING ICEBERG` in your normal Databricks session.
# MAGIC
# MAGIC ### What it does
# MAGIC 1. Creates two widgets, `catalog` and `schema`.
# MAGIC 2. Creates the schema if it is missing, and a volume `course_files` for sample files and stream checkpoints.
# MAGIC 3. Makes that schema the current one, so the notebooks can use short table names.
# MAGIC 4. Defines a few helpers.
# MAGIC
# MAGIC You need `USE CATALOG` and `CREATE SCHEMA` on the catalog, or an existing schema where you may create tables and volumes.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Choose the catalog and schema
# MAGIC The default catalog is the current one of your session. If your tables must go elsewhere, change the widgets and run the notebook again.
# MAGIC
# MAGIC **Use a schema only for this course.** The notebooks drop and recreate their own tables in it.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalog", spark.sql("SELECT current_catalog()").first()[0])
dbutils.widgets.text("schema", "iceberg_course")
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()

if CATALOG in ("hive_metastore", "spark_catalog", "samples", "system"):
    raise ValueError(f"'{CATALOG}' cannot hold managed Iceberg tables. Set the 'catalog' widget to a Unity Catalog catalog.")

spark.sql(f"USE CATALOG `{CATALOG}`")
if not spark.sql(f"SHOW SCHEMAS LIKE '{SCHEMA}'").count():
    spark.sql(f"CREATE SCHEMA `{SCHEMA}` COMMENT 'Tables of the Iceberg course'")
spark.sql(f"USE SCHEMA `{SCHEMA}`")
spark.sql("CREATE VOLUME IF NOT EXISTS course_files")
FILES = f"/Volumes/{CATALOG}/{SCHEMA}/course_files"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Helpers
# MAGIC | Name | What it does |
# MAGIC |---|---|
# MAGIC | `fresh(table, ...)` | Drops tables, so that a notebook can run again from the top |
# MAGIC | `clear_folder(path, ...)` | Deletes folders with sample files or checkpoints, if they exist |
# MAGIC | `history(table)` | `DESCRIBE HISTORY` with the useful columns, oldest first |
# MAGIC | `current_version(table)` | The newest version number |
# MAGIC | `detail(table)` | `DESCRIBE DETAIL`: format, number of files, size, clustering columns |
# MAGIC | `file_layout(table, column)` | One row per data file: row count, and smallest and largest value of the column |
# MAGIC | `candidate_files(table, column, low, high)` | How many files have a range that overlaps `low` to `high`. File statistics cannot skip these. |
# MAGIC | `expect_error(fn)` | Runs something that should fail, and prints the reason |
# MAGIC | `try_feature(needs, fn)` | Runs something that needs a newer runtime or extra permission. If it fails, it prints the requirement and the error, and the notebook continues. |
# MAGIC
# MAGIC `file_layout` uses the hidden `_metadata` column, which tells you the file that each row came from.

# COMMAND ----------

def fresh(*tables):
    for table in tables:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def clear_folder(*paths):
    for path in paths:
        try:
            dbutils.fs.rm(path, True)
        except Exception as error:
            if "FileNotFound" not in str(error) and "No such file" not in str(error):
                raise


def history(table):
    return (spark.sql(f"DESCRIBE HISTORY {table}")
            .select("version", "timestamp", "operation", "operationParameters", "operationMetrics").orderBy("version"))


def current_version(table):
    return spark.sql(f"DESCRIBE HISTORY {table}").agg(F.max("version")).first()[0]


def detail(table):
    return spark.sql(f"DESCRIBE DETAIL {table}").select("format", "numFiles", "sizeInBytes", "clusteringColumns")


def file_layout(table, column):
    return (spark.table(table).groupBy(F.col("_metadata.file_name").alias("file"))
            .agg(F.count("*").alias("rows"), F.min(column).alias("min_value"), F.max(column).alias("max_value"))
            .orderBy("min_value"))


def candidate_files(table, column, low, high):
    layout = file_layout(table, column)
    return layout.where((F.col("min_value") <= F.lit(high)) & (F.col("max_value") >= F.lit(low))).count(), layout.count()


def _short(error):
    return str(error).strip().split("\n")[0][:300]


def expect_error(fn):
    try:
        fn()
    except Exception as error:
        print("Failed as expected:", _short(error))
    else:
        print("No error was raised. Your runtime may support this now, so check the current docs.")


def try_feature(needs, fn):
    try:
        return fn()
    except Exception as error:
        print(f"Skipped. This step needs: {needs}\nError: {_short(error)}")


print(f"Ready. Tables go to {CATALOG}.{SCHEMA}")
