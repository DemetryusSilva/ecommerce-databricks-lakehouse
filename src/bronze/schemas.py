from __future__ import annotations

from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
    DecimalType,
)

customers_schema = StructType(
    [
        StructField("customer_id", StringType(), True),
        StructField("full_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("country", StringType(), True),
        StructField("created_at", StringType(), True),  # parse later
    ]
)

products_schema = StructType(
    [
        StructField("product_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("unit_price", StringType(), True),  # parse later
        StructField("active", StringType(), True),
    ]
)

orders_schema = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("order_ts", StringType(), True),
        StructField("order_status", StringType(), True),
        StructField("currency", StringType(), True),
    ]
)

order_items_schema = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("line_id", IntegerType(), True),
        StructField("product_id", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", StringType(), True),  # parse later
        StructField("discount_pct", StringType(), True),
        StructField("tax_pct", StringType(), True),
    ]
)
