from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.config import load_settings
from src.common.io import read_table, write_table
from src.common.logging import get_logger

log = get_logger(__name__)


def build_fact_order_items(spark: SparkSession) -> None:
    settings = load_settings()

    orders = read_table(spark, settings, "silver", "orders")
    items = read_table(spark, settings, "silver", "order_items")
    dim_customer = read_table(spark, settings, "gold", "dim_customer")
    dim_product = read_table(spark, settings, "gold", "dim_product")
    dim_date = read_table(spark, settings, "gold", "dim_date")

    fact = (
        items.alias("i")
        .join(orders.alias("o"), on=F.col("i.order_id") == F.col("o.order_id"), how="left")
        .join(dim_customer.alias("dc"), on=F.col("o.customer_id") == F.col("dc.customer_id"), how="left")
        .join(dim_product.alias("dp"), on=F.col("i.product_id") == F.col("dp.product_id"), how="left")
        .withColumn("order_date", F.to_date("o.order_ts"))
        .join(dim_date.alias("dd"), on=F.col("order_date") == F.col("dd.date"), how="left")
        .withColumn("gross_total", (F.col("i.quantity") * F.col("i.unit_price")).cast("decimal(18,2)"))
        .withColumn("discount_amount", (F.col("gross_total") * (F.col("i.discount_pct") / F.lit(100))).cast("decimal(18,2)"))
        .withColumn("taxable_total", (F.col("gross_total") - F.col("discount_amount")).cast("decimal(18,2)"))
        .withColumn("tax_amount", (F.col("taxable_total") * (F.col("i.tax_pct") / F.lit(100))).cast("decimal(18,2)"))
        .withColumn("net_total", (F.col("taxable_total") + F.col("tax_amount")).cast("decimal(18,2)"))
        .select(
            F.abs(F.xxhash64(F.col("o.order_id"), F.col("i.line_id"))).alias("order_item_sk"),
            F.col("o.order_id").alias("order_id"),
            F.col("i.line_id").alias("line_id"),
            F.col("dc.customer_sk").alias("customer_sk"),
            F.col("dp.product_sk").alias("product_sk"),
            F.col("dd.date_sk").alias("date_sk"),
            F.col("o.order_ts").alias("order_ts"),
            F.col("o.order_status").alias("order_status"),
            F.col("o.currency").alias("currency"),
            F.col("i.quantity").alias("quantity"),
            F.col("i.unit_price").alias("unit_price"),
            F.col("i.discount_pct").alias("discount_pct"),
            F.col("i.tax_pct").alias("tax_pct"),
            F.col("gross_total"),
            F.col("discount_amount"),
            F.col("tax_amount"),
            F.col("net_total"),
        )
    )

    write_table(fact, settings, "gold", "fact_order_items", mode="overwrite")
    log.info("Gold fact_order_items built")


def build_kpi_daily(spark: SparkSession) -> None:
    settings = load_settings()
    fact = read_table(spark, settings, "gold", "fact_order_items")
    dim_date = read_table(spark, settings, "gold", "dim_date")

    kpi = (
        fact.join(dim_date, on="date_sk", how="left")
        .groupBy("date")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.sum("quantity").alias("items_sold"),
            F.sum("net_total").alias("revenue_net"),
        )
        .orderBy("date")
    )

    write_table(kpi, settings, "gold", "kpi_daily", mode="overwrite")
    log.info("Gold kpi_daily built")
