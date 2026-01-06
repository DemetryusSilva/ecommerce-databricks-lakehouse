from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.config import load_settings
from src.common.io import read_table, write_table
from src.common.logging import get_logger

log = get_logger(__name__)


def build_dim_customer(spark: SparkSession) -> None:
    settings = load_settings()
    s = read_table(spark, settings, "silver", "customers")

    df = (
        s.select("customer_id", "full_name", "email", "country", "created_at")
        .dropDuplicates(["customer_id"])
        .withColumn("customer_sk", F.abs(F.xxhash64(F.col("customer_id"))))
        .select("customer_sk", "customer_id", "full_name", "email", "country", "created_at")
    )

    write_table(df, settings, "gold", "dim_customer", mode="overwrite")
    log.info("Gold dim_customer built")
