from __future__ import annotations

from typing import Sequence

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def deduplicate(df: DataFrame, key_cols: Sequence[str], order_col: str = "ingestion_ts") -> DataFrame:
    """Keep the latest row per key_cols ordered by order_col desc."""
    w = Window.partitionBy(*[F.col(c) for c in key_cols]).orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")
