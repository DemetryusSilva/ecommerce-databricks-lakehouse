# Databricks notebook source
# MAGIC %md
# MAGIC # Data Quality and Observability (basic)

# COMMAND ----------

from src.quality.run_quality import run_quality

run_quality(spark)

# COMMAND ----------

# MAGIC %md
# MAGIC Results are stored under `/tmp/ecommerce_lakehouse/quality/quality_results` for portability.
# MAGIC In production, you would store quality results in a managed Delta table and alert on FAIL rules.
