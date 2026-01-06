from __future__ import annotations

from pyspark.sql import functions as F

from src.silver.dedup import deduplicate


def test_deduplicate_keeps_latest(spark):
    df = spark.createDataFrame(
        [
            ("C001", "2025-01-01 10:00:00"),
            ("C001", "2025-01-02 10:00:00"),
            ("C002", "2025-01-01 09:00:00"),
        ],
        ["customer_id", "ingestion_ts"],
    ).withColumn("ingestion_ts", F.to_timestamp("ingestion_ts"))

    out = deduplicate(df, ["customer_id"], "ingestion_ts")
    rows = {r["customer_id"]: r["ingestion_ts"] for r in out.collect()}

    assert len(rows) == 2
    assert str(rows["C001"])[:10] == "2025-01-02"
