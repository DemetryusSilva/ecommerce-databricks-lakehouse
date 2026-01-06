# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze ingestion (CSV + API payloads)

# COMMAND ----------

from src.bronze.ingest_csv import ingest_csv
from src.bronze.ingest_api import ingest_api_payloads

ingest_csv(spark, data_dir="data/raw")
ingest_api_payloads(spark, api_dir="data/raw/api")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Example: show Bronze customers
# MAGIC -- Replace with your UC catalog/schema if needed
# MAGIC SELECT * FROM main.ecommerce.bronze_customers LIMIT 10
