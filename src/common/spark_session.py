from __future__ import annotations

import os
from typing import Optional

from pyspark.sql import SparkSession

from .logging import get_logger

log = get_logger(__name__)


def build_spark(app_name: str = "ecommerce-lakehouse", master: Optional[str] = None) -> SparkSession:
    """Build a SparkSession suitable for local dev/tests.

    Databricks provides its own Spark session (spark). Locally, we create one.
    """
    master = master or os.getenv("SPARK_MASTER", "local[*]")

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.sql.session.timeZone", os.getenv("SPARK_TIMEZONE", "UTC"))
    )

    # Delta Lake is native on Databricks. Locally, we keep this optional.
    # If you want local Delta support, install delta-spark and set these configs:
    # - spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension
    # - spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog
    # We do not force them to keep CI lightweight.
    spark = builder.getOrCreate()
    log.info("Spark created: %s", spark.version)
    return spark
