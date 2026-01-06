from __future__ import annotations

from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.config import load_settings
from src.common.io import read_table, write_table
from src.common.logging import get_logger

log = get_logger(__name__)


def build_dim_date(spark: SparkSession) -> None:
    settings = load_settings()
    orders = read_table(spark, settings, "silver", "orders").select(F.to_date("order_ts").alias("d")).na.drop()

    min_max = orders.agg(F.min("d").alias("min_d"), F.max("d").alias("max_d")).collect()[0]
    min_d = min_max["min_d"]
    max_d = min_max["max_d"]

    if min_d is None or max_d is None:
        # fallback to a small date range
        min_d = date(2025, 1, 1)
        max_d = date(2025, 1, 31)

    df = (
        spark.range(0, 1)
        .select(F.sequence(F.lit(min_d), F.lit(max_d)).alias("dates"))
        .select(F.explode("dates").alias("date"))
        .withColumn("date_sk", F.date_format("date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("date"))
        .withColumn("month", F.month("date"))
        .withColumn("day", F.dayofmonth("date"))
        .withColumn("week_of_year", F.weekofyear("date"))
        .withColumn("day_of_week", F.date_format("date", "u").cast("int"))
    ).select("date_sk", "date", "year", "month", "day", "week_of_year", "day_of_week")

    write_table(df, settings, "gold", "dim_date", mode="overwrite")
    log.info("Gold dim_date built (%s to %s)", min_d, max_d)
