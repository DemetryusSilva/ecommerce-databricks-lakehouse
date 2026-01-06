from __future__ import annotations

from pyspark.sql import functions as F

from src.quality.checks import in_set, not_null, unique


def test_not_null(spark):
    df = spark.createDataFrame([(None,), ("A",)], ["customer_id"])
    assert not_null(df, ["customer_id"]) == 1


def test_unique(spark):
    df = spark.createDataFrame([("A",), ("A",), ("B",)], ["customer_id"])
    assert unique(df, ["customer_id"]) == 1


def test_in_set(spark):
    df = spark.createDataFrame([("paid",), ("INVALID",)], ["order_status"])
    assert in_set(df, "order_status", ["created", "paid"]) == 1
