# Databricks notebook source
# MAGIC %md
# MAGIC # Setup
# MAGIC This notebook configures the environment and shows how to run the pipeline in Databricks.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1) Repo & dependencies
# MAGIC Databricks Runtime already includes Spark + Delta Lake.
# MAGIC If you want to install extra libs, use %pip below.

# COMMAND ----------

# MAGIC %pip install pyyaml requests

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2) Create schema (Unity Catalog)
# MAGIC Adjust catalog/schema in `src/config/settings.yaml` if needed.

# COMMAND ----------

from src.common.config import load_settings

settings = load_settings()
spark.sql(f"CREATE CATALOG IF NOT EXISTS {settings.catalog}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {settings.catalog}.{settings.schema}")
print("Catalog/Schema ready:", settings.catalog, settings.schema)
