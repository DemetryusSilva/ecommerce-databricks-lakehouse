from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F


def safe_trim(col: str) -> Column:
    return F.when(F.col(col).isNull(), F.lit(None)).otherwise(F.trim(F.col(col)))


def normalize_email(col: str) -> Column:
    return F.lower(safe_trim(col))


def to_decimal(col: str, scale: int = 2) -> Column:
    # Spark decimal precision: choose something safe for currency
    return F.col(col).cast(f"decimal(18,{scale})")
