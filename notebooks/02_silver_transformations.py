# Databricks notebook source
# MAGIC %md
# MAGIC # Silver transformations (clean + dedup + types)

# COMMAND ----------

from src.silver.transform_customers import build_silver_customers
from src.silver.transform_products import build_silver_products
from src.silver.transform_orders import build_silver_orders
from src.silver.transform_order_items import build_silver_order_items

build_silver_customers(spark)
build_silver_products(spark)
build_silver_orders(spark)
build_silver_order_items(spark)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT order_status, COUNT(*) c
# MAGIC FROM main.ecommerce.silver_orders
# MAGIC GROUP BY order_status
# MAGIC ORDER BY c DESC
