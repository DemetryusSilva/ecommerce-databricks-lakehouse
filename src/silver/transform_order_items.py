from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.config import load_settings
from src.common.io import read_table, write_table
from src.common.utils import safe_trim, to_decimal
from src.common.logging import get_logger
from .dedup import deduplicate

log = get_logger(__name__)


def build_silver_order_items(spark: SparkSession) -> None:
    settings = load_settings()
    b = read_table(spark, settings, "bronze", "order_items")

    df = (
        b.select(
            safe_trim("order_id").alias("order_id"),
            F.col("line_id").cast("int").alias("line_id"),
            safe_trim("product_id").alias("product_id"),
            F.col("quantity").cast("int").alias("quantity"),
            to_decimal("unit_price").alias("unit_price"),
            to_decimal("discount_pct").alias("discount_pct"),
            to_decimal("tax_pct").alias("tax_pct"),
            F.col("ingestion_ts"),
            F.col("source_file"),
        )
        .withColumn("discount_pct", F.when(F.col("discount_pct").isNull(), F.lit(0)).otherwise(F.col("discount_pct")))
        .withColumn("tax_pct", F.when(F.col("tax_pct").isNull(), F.lit(0)).otherwise(F.col("tax_pct")))
    )

    # Natural key for items is (order_id, line_id). Keep latest per key.
    df = deduplicate(df, ["order_id", "line_id"], "ingestion_ts")
    write_table(df, settings, "silver", "order_items", mode="overwrite")
    log.info("Silver order_items built")
