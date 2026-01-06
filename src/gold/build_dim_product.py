from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.config import load_settings
from src.common.io import read_table, write_table
from src.common.logging import get_logger

log = get_logger(__name__)


def build_dim_product(spark: SparkSession) -> None:
    settings = load_settings()
    s = read_table(spark, settings, "silver", "products")

    df = (
        s.select("product_id", "product_name", "category", "brand", "unit_price", "active")
        .dropDuplicates(["product_id"])
        .withColumn("product_sk", F.abs(F.xxhash64(F.col("product_id"))))
        .select("product_sk", "product_id", "product_name", "category", "brand", "unit_price", "active")
    )

    write_table(df, settings, "gold", "dim_product", mode="overwrite")
    log.info("Gold dim_product built")
