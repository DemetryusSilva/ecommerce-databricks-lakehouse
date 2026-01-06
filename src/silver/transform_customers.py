from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.config import load_settings
from src.common.io import read_table, write_table
from src.common.utils import normalize_email, safe_trim
from src.common.logging import get_logger
from .dedup import deduplicate

log = get_logger(__name__)


def build_silver_customers(spark: SparkSession) -> None:
    settings = load_settings()
    b = read_table(spark, settings, "bronze", "customers")

    df = (
        b.select(
            safe_trim("customer_id").alias("customer_id"),
            safe_trim("full_name").alias("full_name"),
            normalize_email("email").alias("email"),
            safe_trim("country").alias("country"),
            F.to_timestamp("created_at").alias("created_at"),
            F.col("ingestion_ts"),
            F.col("source_file"),
        )
        .withColumn("country", F.when(F.col("country").isNull(), F.lit("Unknown")).otherwise(F.col("country")))
    )

    df = deduplicate(df, ["customer_id"], "ingestion_ts")

    # Drop obvious bad rows (optional). Keep nulls to let quality checks fail visibly.
    write_table(df, settings, "silver", "customers", mode="overwrite")
    log.info("Silver customers built")
