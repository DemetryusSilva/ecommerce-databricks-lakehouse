# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: Star Schema (dim/fact)

# COMMAND ----------

from src.gold.build_dim_customer import build_dim_customer
from src.gold.build_dim_product import build_dim_product
from src.gold.build_dim_date import build_dim_date
from src.gold.build_fact_orders import build_fact_order_items, build_kpi_daily

build_dim_customer(spark)
build_dim_product(spark)
build_dim_date(spark)
build_fact_order_items(spark)
build_kpi_daily(spark)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT date, revenue_net, orders
# MAGIC FROM main.ecommerce.kpi_daily
# MAGIC ORDER BY date
# MAGIC LIMIT 30
