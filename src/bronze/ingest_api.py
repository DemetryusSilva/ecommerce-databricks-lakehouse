from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.common.config import load_settings
from src.common.io import write_table
from src.common.logging import get_logger

log = get_logger(__name__)

api_schema = StructType(
    [
        StructField("payload_id", StringType(), True),
        StructField("endpoint", StringType(), True),
        StructField("payload_json", StringType(), True),
    ]
)


def ingest_api_payloads(spark: SparkSession, api_dir: str = "data/raw/api") -> None:
    """Ingest API payloads saved as JSON lines (one record per line).

    This keeps the project reproducible without requiring external API calls.
    """
    settings = load_settings()
    p = Path(api_dir)
    if not p.exists():
        log.warning("API directory not found: %s (skipping)", api_dir)
        return

    df = (
        spark.read.format("json")
        .schema(api_schema)
        .load(str(p / "*.jsonl"))
        .withColumn("ingestion_ts", F.current_timestamp())
        .withColumn("source_endpoint", F.col("endpoint"))
    )

    write_table(df, settings, "bronze", "api_payloads", mode="overwrite")
    log.info("Bronze API payloads ingested (%s)", api_dir)
