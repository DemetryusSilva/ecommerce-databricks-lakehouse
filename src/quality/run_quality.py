from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List

import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.config import load_settings
from src.common.io import read_table, write_table
from src.common.logging import get_logger
from .checks import CheckResult, fk_exists, gt, in_set, not_null, unique

log = get_logger(__name__)


def _resolve_table(spark: SparkSession, settings, layer: str, table_alias: str):
    return read_table(spark, settings, layer, table_alias)


def run_quality(spark: SparkSession, rules_path: str = "src/config/quality_rules.yaml") -> None:
    settings = load_settings()

    with open(rules_path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    results: List[CheckResult] = []
    run_ts = datetime.now(timezone.utc).isoformat()

    for r in cfg["rules"]:
        name = r["name"]
        layer = r["layer"]
        table_alias = r["table"]
        rule_type = r["type"]

        df = _resolve_table(spark, settings, layer, table_alias)

        violations = 0
        sample_query = ""

        if rule_type == "not_null":
            cols = r["columns"]
            violations = not_null(df, cols)
            sample_query = f"SELECT * FROM {layer}.{table_alias} WHERE " + " OR ".join([f"{c} IS NULL" for c in cols])

        elif rule_type == "unique":
            cols = r["columns"]
            violations = unique(df, cols)
            sample_query = f"SELECT {', '.join(cols)}, COUNT(*) c FROM {layer}.{table_alias} GROUP BY {', '.join(cols)} HAVING c > 1"

        elif rule_type == "in_set":
            col = r["column"]
            allowed = r["allowed_values"]
            violations = in_set(df, col, allowed)
            sample_query = f"SELECT * FROM {layer}.{table_alias} WHERE {col} NOT IN ({', '.join([repr(v) for v in allowed])})"

        elif rule_type == "fk_exists":
            col = r["column"]
            ref_layer = r["ref_layer"]
            ref_table = r["ref_table"]
            ref_col = r["ref_column"]
            ref_df = _resolve_table(spark, settings, ref_layer, ref_table)
            violations = fk_exists(df, ref_df, col, ref_col)
            sample_query = f"""-- anti-join example
SELECT d.*
FROM {layer}.{table_alias} d
LEFT JOIN {ref_layer}.{ref_table} r ON d.{col} = r.{ref_col}
WHERE d.{col} IS NOT NULL AND r.{ref_col} IS NULL"""

        elif rule_type == "gt":
            col = r["column"]
            threshold = r["threshold"]
            violations = gt(df, col, threshold)
            sample_query = f"SELECT * FROM {layer}.{table_alias} WHERE {col} <= {threshold}"

        else:
            raise ValueError(f"Unsupported rule type: {rule_type}")

        status = "PASS" if violations == 0 else "FAIL"
        results.append(
            CheckResult(
                rule_name=name,
                layer=layer,
                table_name=table_alias,
                status=status,
                violations_count=int(violations),
                sample_query=sample_query,
            )
        )

        log.info("Rule %s => %s (violations=%s)", name, status, violations)

    # Persist results
    out_df = spark.createDataFrame([r.__dict__ for r in results]).withColumn("run_ts", F.lit(run_ts))
    write_table(out_df, settings, "gold", "kpi_daily", mode="overwrite")  # placeholder to ensure path exists

    # Also write a dedicated results dataset under base_path for portability
    # (Not stored as a named table to keep local + databricks consistent)
    out_path = f"{settings.base_path}/quality/quality_results"
    out_df.write.mode("overwrite").parquet(out_path)
    log.info("Quality results written to %s", out_path)
