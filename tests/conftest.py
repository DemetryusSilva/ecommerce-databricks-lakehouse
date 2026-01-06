from __future__ import annotations

import pytest
from pyspark.sql import SparkSession

from src.common.spark_session import build_spark


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    spark = build_spark(app_name="ecommerce-tests")
    yield spark
    spark.stop()
