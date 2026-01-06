# Architecture

This project implements an end-to-end E-commerce Lakehouse using a Bronze/Silver/Gold medallion architecture.

```mermaid
flowchart LR
  A[CSV files] --> B[Bronze tables]
  C[API JSON payloads] --> B
  B --> D[Silver: clean + dedup + standardize]
  D --> E[Gold: star schema (dims + fact)]
  E --> F[KPIs / BI queries]
  D --> G[Data Quality checks]
  E --> G
```

## Layers

- **Bronze**: raw ingest with minimal changes, plus metadata (ingestion_ts, source).
- **Silver**: validated types, normalization, dedup, basic business rules.
- **Gold**: dimensional model for analytics and BI (fact + dimensions) + KPI aggregations.
