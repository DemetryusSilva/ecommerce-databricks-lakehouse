from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.config import load_settings
from src.common.io import write_table
from src.common.logging import get_logger
from .schemas import customers_schema, products_schema, orders_schema, order_items_schema

log = get_logger(__name__)


def ingest_csv(spark: SparkSession, data_dir: str = "data/raw") -> None:
    settings = load_settings()

    base = Path(data_dir)
    files = {
        "customers": (base / "customers.csv", customers_schema),
        "products": (base / "products.csv", products_schema),
        "orders": (base / "orders.csv", orders_schema),
        "order_items": (base / "order_items.csv", order_items_schema),
    }

    for alias, (path, schema) in files.items():
        df = (
            spark.read.format("csv")
            .option("header", True)
            .schema(schema)
            .load(str(path))
            .withColumn("ingestion_ts", F.current_timestamp())
            .withColumn("source_file", F.lit(str(path)))
        )

        write_table(df, settings, "bronze", alias, mode="overwrite")
        log.info("Bronze ingest complete for %s", alias)
