# Databricks notebook source
# MAGIC %md
# MAGIC # Connecting Spark, Flink, Trino and Snowflake
# MAGIC **Goal:** know the configuration and the limits for each engine.
# MAGIC
# MAGIC This notebook is about design. The configurations run in the **other** engine, so the code cells here only build them for your workspace.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell selects the catalog and schema from the widgets at the top of the notebook, and defines a few small helpers. Everything runs in your **normal Databricks session**.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Setup by an administrator
# MAGIC **Concept.** Two switches control external access, on top of the normal grants:
# MAGIC
# MAGIC 1. *External data access* on the metastore. It is off by default.
# MAGIC 2. The privilege `EXTERNAL USE SCHEMA`. It is not part of `ALL PRIVILEGES`, so that nobody gets it by accident. Only the owner of the catalog can grant it.
# MAGIC
# MAGIC **What the code does.** It prints the grants for a service principal. Give only what is needed: `MODIFY` is only for writers.

# COMMAND ----------

print(f"""
GRANT USE CATALOG ON CATALOG `{CATALOG}` TO `etl-external`;
GRANT USE SCHEMA, SELECT ON SCHEMA `{CATALOG}`.`{SCHEMA}` TO `etl-external`;
GRANT EXTERNAL USE SCHEMA ON SCHEMA `{CATALOG}`.`{SCHEMA}` TO `etl-external`;
-- writers only:
GRANT MODIFY, CREATE TABLE ON SCHEMA `{CATALOG}`.`{SCHEMA}` TO `etl-external`;
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Open-source Spark
# MAGIC **Concept.** A Spark catalog is a set of properties. Any Iceberg REST catalog uses the same ones, so only the address and the login are specific to Databricks. The bundle for the cloud (`aws`, `azure` or `gcp`) gives access to storage.
# MAGIC
# MAGIC Databricks recommends Iceberg client **1.9.2 or later**. Use OAuth with a service principal for jobs, and not a personal token.
# MAGIC
# MAGIC **Do not do this inside Databricks.** The runtime has its own Iceberg support, and the documentation says that external Iceberg JARs are not supported on Databricks clusters.

# COMMAND ----------

from databricks.sdk import WorkspaceClient
host = WorkspaceClient().config.host.rstrip("/")
print(f"""
pyspark \\
  --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.apache.iceberg:iceberg-aws-bundle:1.12.0 \\
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \\
  --conf spark.sql.catalog.uc=org.apache.iceberg.spark.SparkCatalog \\
  --conf spark.sql.catalog.uc.type=rest \\
  --conf spark.sql.catalog.uc.rest.auth.type=oauth2 \\
  --conf spark.sql.catalog.uc.uri={host}/api/2.1/unity-catalog/iceberg-rest \\
  --conf spark.sql.catalog.uc.oauth2-server-uri={host}/oidc/v1/token \\
  --conf spark.sql.catalog.uc.credential=<client-id>:<client-secret> \\
  --conf spark.sql.catalog.uc.scope=all-apis \\
  --conf spark.sql.catalog.uc.warehouse={CATALOG}

# then:  SELECT * FROM uc.{SCHEMA}.py_orders.snapshots;
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Snowflake
# MAGIC **Concept.** Snowflake needs a **catalog integration** that points to the endpoint. After that, either a **catalog-linked database** finds schemas and tables automatically, or you create each table by hand and refresh it yourself. The first way is easier to operate.

# COMMAND ----------

print(f"""
CREATE OR REPLACE CATALOG INTEGRATION databricks_uc
  CATALOG_SOURCE = ICEBERG_REST
  TABLE_FORMAT = ICEBERG
  CATALOG_NAMESPACE = '{SCHEMA}'
  REST_CONFIG = (CATALOG_URI = '{host}/api/2.1/unity-catalog/iceberg-rest' WAREHOUSE = '{CATALOG}' ACCESS_DELEGATION_MODE = VENDED_CREDENTIALS)
  REST_AUTHENTICATION = (TYPE = BEARER BEARER_TOKEN = '<token>')
  ENABLED = TRUE;
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Flink and Trino
# MAGIC **Concept.**
# MAGIC
# MAGIC | Engine | Good for | Watch out |
# MAGIC |---|---|---|
# MAGIC | **Flink** | Appending events with low delay | Upsert mode writes **equality deletes**, which Unity Catalog refuses. Append to a raw table and merge in Databricks. |
# MAGIC | **Trino** | Interactive queries over several catalogs | Check that your version supports v3 before you upgrade tables |
# MAGIC
# MAGIC ## 5. Credential vending
# MAGIC **Concept.** The external engine never gets permanent keys for your storage.
# MAGIC
# MAGIC 1. It asks Unity Catalog for a table.
# MAGIC 2. Unity Catalog checks the grants.
# MAGIC 3. It answers with the metadata location and **temporary credentials** for this table only. By default they are valid for one hour.
# MAGIC
# MAGIC **The limit:** credentials open **files**, not rows. Row filters and column masks need special support, which the documentation describes as cross-engine access control with minimum client versions. If you are not sure, share a separate table that contains only the permitted data.
# MAGIC
# MAGIC ## 6. Decide who writes
# MAGIC **Concept.** Technically, many engines can write to one table. In practice, give each table **one writing team**. Otherwise nobody can explain a bad row, and conflicts are frequent.
# MAGIC
# MAGIC | Need | Pattern |
# MAGIC |---|---|
# MAGIC | Other engines only **read** | Managed Iceberg, or Delta with Iceberg reads |
# MAGIC | Flink or EMR **writes**, Databricks refines | Raw table written outside, curated table written by Databricks |
# MAGIC | Both change the same rows | Avoid it. Send changes to one of them. |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. All engines use one endpoint, and the settings are standard Iceberg settings.
# MAGIC 2. `EXTERNAL USE SCHEMA` and external data access are the usual reasons for "access denied".
# MAGIC 3. One table, one catalog, one writing team.
# MAGIC
# MAGIC **Sources:** [Access from Iceberg clients](https://docs.databricks.com/aws/en/external-access/iceberg), [Credential vending](https://docs.databricks.com/aws/en/external-access/credential-vending)
# MAGIC
# MAGIC **Next:** `02_delta_and_foreign_tables/01_delta_with_iceberg_reads`
