from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.config import load_settings
from src.common.io import read_table, write_table
from src.common.utils import safe_trim
from src.common.logging import get_logger
from .dedup import deduplicate

log = get_logger(__name__)


def build_silver_orders(spark: SparkSession) -> None:
    settings = load_settings()
    b = read_table(spark, settings, "bronze", "orders")

    df = (
        b.select(
            safe_trim("order_id").alias("order_id"),
            safe_trim("customer_id").alias("customer_id"),
            F.to_timestamp("order_ts").alias("order_ts"),
            F.lower(safe_trim("order_status")).alias("order_status"),
            safe_trim("currency").alias("currency"),
            F.col("ingestion_ts"),
            F.col("source_file"),
        )
        .withColumn("currency", F.when(F.col("currency").isNull(), F.lit("EUR")).otherwise(F.col("currency")))
    )

    df = deduplicate(df, ["order_id"], "ingestion_ts")
    write_table(df, settings, "silver", "orders", mode="overwrite")
    log.info("Silver orders built")
