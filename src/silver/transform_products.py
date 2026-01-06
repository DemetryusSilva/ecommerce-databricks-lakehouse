from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.config import load_settings
from src.common.io import read_table, write_table
from src.common.utils import safe_trim, to_decimal
from src.common.logging import get_logger
from .dedup import deduplicate

log = get_logger(__name__)


def build_silver_products(spark: SparkSession) -> None:
    settings = load_settings()
    b = read_table(spark, settings, "bronze", "products")

    df = (
        b.select(
            safe_trim("product_id").alias("product_id"),
            safe_trim("product_name").alias("product_name"),
            safe_trim("category").alias("category"),
            safe_trim("brand").alias("brand"),
            to_decimal("unit_price").alias("unit_price"),
            F.col("active").cast("boolean").alias("active"),
            F.col("ingestion_ts"),
            F.col("source_file"),
        )
        .withColumn("active", F.when(F.col("active").isNull(), F.lit(True)).otherwise(F.col("active")))
    )

    df = deduplicate(df, ["product_id"], "ingestion_ts")
    write_table(df, settings, "silver", "products", mode="overwrite")
    log.info("Silver products built")
