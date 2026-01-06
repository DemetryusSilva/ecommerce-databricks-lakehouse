from __future__ import annotations

import argparse

from src.common.spark_session import build_spark
from src.common.logging import get_logger

from src.bronze.ingest_csv import ingest_csv
from src.bronze.ingest_api import ingest_api_payloads

from src.silver.transform_customers import build_silver_customers
from src.silver.transform_products import build_silver_products
from src.silver.transform_orders import build_silver_orders
from src.silver.transform_order_items import build_silver_order_items

from src.gold.build_dim_customer import build_dim_customer
from src.gold.build_dim_product import build_dim_product
from src.gold.build_dim_date import build_dim_date
from src.gold.build_fact_orders import build_fact_order_items, build_kpi_daily

log = get_logger(__name__)


def run_all(data_dir: str = "data/raw", api_dir: str = "data/raw/api") -> None:
    spark = build_spark()
    ingest_csv(spark, data_dir=data_dir)
    ingest_api_payloads(spark, api_dir=api_dir)

    build_silver_customers(spark)
    build_silver_products(spark)
    build_silver_orders(spark)
    build_silver_order_items(spark)

    build_dim_customer(spark)
    build_dim_product(spark)
    build_dim_date(spark)
    build_fact_order_items(spark)
    build_kpi_daily(spark)

    log.info("Pipeline completed successfully")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--data-dir", default="data/raw")
    p.add_argument("--api-dir", default="data/raw/api")
    args = p.parse_args()
    run_all(data_dir=args.data_dir, api_dir=args.api_dir)


if __name__ == "__main__":
    main()
