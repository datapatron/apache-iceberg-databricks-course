# Learn Apache Iceberg on Databricks with PySpark

42 notebooks in Databricks `.py` source format, plus the shared `lab_setup`. All tables are **Unity Catalog managed Iceberg tables**, created in your normal Databricks session. Nothing extra is installed, except PyIceberg in one notebook.

## Import
- **Git folder (recommended):** in the Databricks workspace, choose **Create > Git folder** and enter the URL of this repository.
- **Databricks CLI:** clone, then `databricks workspace import-dir notebooks /Users/<you>/iceberg-course`

Keep the folder structure, because the notebooks call `lab_setup` by relative path. Start with `notebooks/00_setup/00_start_here`. It checks which features your compute supports.

## Compute and permissions
- **Serverless**, or Databricks Runtime **18 LTS** or later. Runtime 19 is needed only for the automatic change data feed.
- A Unity Catalog catalog where you may create a schema, tables and a volume. Two widgets, `catalog` and `schema`, select the place. The default schema is `iceberg_course`.
- Use this schema only for the course. The notebooks drop and recreate their own tables in it.

## Features that managed Iceberg does not have
Branches, tags, partition transforms and the open-source maintenance procedures are explained as concepts, next to the native way: staging tables, deep clones, `CLUSTER BY`, `OPTIMIZE`, `VACUUM` and predictive optimization.

## What was tested
- The facts were checked in the official docs in December 2026.
- The logic of all notebooks was run locally with a **stand-in** (Delta Lake on open-source Spark 4.1.4 in place of managed Iceberg).
- The notebooks were **not run on a Databricks workspace**. Steps that the stand-in cannot do, for example `DEEP CLONE`, `CLUSTER BY AUTO`, `INSERT REPLACE USING`, geospatial types, system tables and the Snowflake configuration, were written from the docs only. `BEGIN ATOMIC` and the REST catalog were simulated.
