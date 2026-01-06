from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from pyspark.sql import DataFrame, SparkSession

from .config import Settings
from .logging import get_logger

log = get_logger(__name__)


@dataclass(frozen=True)
class TableRef:
    layer: str
    name: str

    def __str__(self) -> str:
        return f"{self.layer}.{self.name}"


def _is_databricks(spark: SparkSession) -> bool:
    try:
        return spark.conf.get("spark.databricks.clusterUsageTags.clusterId", None) is not None
    except Exception:
        return False


def _format_for(spark: SparkSession) -> str:
    # On Databricks, Delta is available. Locally, we default to parquet to avoid heavy deps.
    return "delta" if _is_databricks(spark) else "parquet"


def table_fqn(settings: Settings, layer: str, table_alias: str) -> str:
    table_name = settings.tables[layer][table_alias]
    return f"{settings.catalog}.{settings.schema}.{table_name}"


def path_for(settings: Settings, layer: str, table_alias: str) -> str:
    return str(Path(settings.base_path) / layer / settings.tables[layer][table_alias])


def write_table(
    df: DataFrame,
    settings: Settings,
    layer: str,
    table_alias: str,
    mode: str = "overwrite",
    partition_by: Optional[list[str]] = None,
) -> None:
    spark = df.sparkSession
    fmt = _format_for(spark)

    if _is_databricks(spark):
        fqn = table_fqn(settings, layer, table_alias)
        writer = df.write.format(fmt).mode(mode)
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.saveAsTable(fqn)
        log.info("Wrote table %s (%s)", fqn, fmt)
    else:
        out_path = path_for(settings, layer, table_alias)
        writer = df.write.format(fmt).mode(mode)
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(out_path)
        log.info("Wrote path %s (%s)", out_path, fmt)


def read_table(spark: SparkSession, settings: Settings, layer: str, table_alias: str) -> DataFrame:
    fmt = _format_for(spark)
    if _is_databricks(spark):
        fqn = table_fqn(settings, layer, table_alias)
        log.info("Reading table %s", fqn)
        return spark.read.format(fmt).table(fqn)
    in_path = path_for(settings, layer, table_alias)
    log.info("Reading path %s", in_path)
    return spark.read.format(fmt).load(in_path)
