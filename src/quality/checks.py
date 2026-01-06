from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class CheckResult:
    rule_name: str
    layer: str
    table_name: str
    status: str
    violations_count: int
    sample_query: str


def not_null(df: DataFrame, columns: List[str]) -> int:
    cond = None
    for c in columns:
        ccond = F.col(c).isNull()
        cond = ccond if cond is None else (cond | ccond)
    return df.filter(cond).count() if cond is not None else 0


def unique(df: DataFrame, columns: List[str]) -> int:
    return (
        df.groupBy(*columns)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )


def in_set(df: DataFrame, column: str, allowed_values: List[Any]) -> int:
    return df.filter(~F.col(column).isin(allowed_values)).count()


def fk_exists(df: DataFrame, ref: DataFrame, column: str, ref_column: str) -> int:
    return df.join(ref.select(F.col(ref_column).alias("_ref")), df[column] == F.col("_ref"), "left")              .filter(F.col("_ref").isNull() & F.col(column).isNotNull()).count()


def gt(df: DataFrame, column: str, threshold: float) -> int:
    return df.filter(F.col(column) <= F.lit(threshold)).count()
