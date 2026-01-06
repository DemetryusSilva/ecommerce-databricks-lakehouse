# Architectural Decisions (ADR-style)

## Grain of the fact table

We use **order item** grain for the fact table because it supports:
- product-level analytics (top products, category performance)
- flexible rollups to order/day/customer dimensions
- consistent aggregation (revenue, quantity, AOV)

## Surrogate keys

We generate surrogate keys using a stable hash of the natural key (xxhash64).
This is deterministic across runs (important for reproducibility) and lightweight.

## Local runs vs Databricks

- In Databricks, the project writes managed **Delta** tables.
- Locally (tests), it writes **parquet** to avoid heavy dependencies, while keeping the transformations identical.
