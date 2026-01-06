from __future__ import annotations

from pyspark.sql import functions as F


def test_fact_can_join_dims(spark):
    # minimal dims
    dim_customer = spark.createDataFrame([(1, "C001")], ["customer_sk", "customer_id"])
    dim_product = spark.createDataFrame([(10, "P001")], ["product_sk", "product_id"])
    dim_date = spark.createDataFrame([(20250101, "2025-01-01")], ["date_sk", "date"]).withColumn("date", F.to_date("date"))

    orders = spark.createDataFrame(
        [("O001", "C001", "2025-01-01 10:00:00", "paid", "EUR")],
        ["order_id", "customer_id", "order_ts", "order_status", "currency"],
    ).withColumn("order_ts", F.to_timestamp("order_ts"))

    items = spark.createDataFrame(
        [("O001", 1, "P001", 2, 10.0, 0.0, 0.0)],
        ["order_id", "line_id", "product_id", "quantity", "unit_price", "discount_pct", "tax_pct"],
    )

    fact = (
        items.alias("i")
        .join(orders.alias("o"), on="order_id", how="left")
        .join(dim_customer.alias("dc"), on=F.col("o.customer_id") == F.col("dc.customer_id"), how="left")
        .join(dim_product.alias("dp"), on=F.col("i.product_id") == F.col("dp.product_id"), how="left")
        .withColumn("order_date", F.to_date("o.order_ts"))
        .join(dim_date.alias("dd"), on=F.col("order_date") == F.col("dd.date"), how="left")
        .select("order_id", "line_id", "dc.customer_sk", "dp.product_sk", "dd.date_sk")
    )

    row = fact.collect()[0]
    assert row["customer_sk"] == 1
    assert row["product_sk"] == 10
    assert row["date_sk"] == 20250101
