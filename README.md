# Lakehouse de E-commerce no Databricks (Bronze / Silver / Gold)

Este repositório é um projeto completo (portfólio) que demonstra um pipeline end-to-end em **arquitetura medallion** com:
- **Bronze**: ingestão de CSV + payloads de API (JSONL) com metadados de ingestão.
- **Silver**: normalização, deduplicação, padronização de tipos e tratamento de dados faltantes.
- **Gold**: **modelo dimensional (star schema)** com dimensões (cliente/produto/tempo) e fato (itens de pedido), além de KPI diário.
- **Data Quality**: regras declarativas (YAML) com execução e resultados auditáveis.
- **CI**: GitHub Actions com lint/format/tests.

## Stack
- Databricks, PySpark, Delta Lake (no Databricks)
- SQL (consultas de consumo)
- Python, PyYAML, Requests
- GitHub Actions (CI)

---

## Estrutura do repositório

- `src/` código do pipeline (bronze/silver/gold/quality)
- `notebooks/` notebooks Databricks para execução guiada
- `data/raw/` dados de exemplo (CSV) + payloads de API (`jsonl`)
- `docs/` arquitetura, modelo dimensional e decisões
- `tests/` testes unitários com PySpark (local)
- `.github/workflows/ci.yaml` pipeline de CI

---

## Como executar no Databricks

1) Importe/clonar este repositório no Databricks Repos.
2) Ajuste `src/config/settings.yaml`:
   - `databricks.catalog`
   - `databricks.schema`
   - `storage.base_path` (se quiser usar Volumes/DBFS; local não se aplica)
3) Execute os notebooks na ordem:
   - `notebooks/00_setup.py`
   - `notebooks/01_bronze_ingestion.py`
   - `notebooks/02_silver_transformations.py`
   - `notebooks/03_gold_dimensional_model.py`
   - `notebooks/04_quality_and_observability.py`

### Tabelas (Databricks)
- Bronze: `bronze_customers`, `bronze_products`, `bronze_orders`, `bronze_order_items`, `bronze_api_payloads`
- Silver: `silver_customers`, `silver_products`, `silver_orders`, `silver_order_items`
- Gold: `dim_customer`, `dim_product`, `dim_date`, `fact_order_items`, `kpi_daily`

---

## Como executar localmente (para testes/CI)

Pré-requisitos:
- Python 3.10+
- Java 17 (para Spark)

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pip install pytest ruff black
pytest
```

> Observação: localmente, o projeto escreve em **parquet** para manter o CI leve.
> No Databricks, ele escreve em **Delta** automaticamente (helper em `src/common/io.py`).

---

## Modelo dimensional (Gold)

Veja `docs/data-model.md`.

Grão da fato: **1 linha por item do pedido** (`fact_order_items`).

---

## Data Quality

Regras em `src/config/quality_rules.yaml` (not_null, unique, domínio, FK exists, threshold).

Execução via notebook `04_quality_and_observability.py` ou via código:
```python
from src.quality.run_quality import run_quality
run_quality(spark)
```

Os resultados são persistidos em:
- `storage.base_path/quality/quality_results` (parquet; portátil)

---

## Exemplos de queries (Gold)

Veja `sql/gold_views.sql` para exemplos.

---

## Roadmap (opcional para evolução)
- CDC (Auto Loader / DLT)
- Incremental merges e SCD2 em dimensões
- Observabilidade com métricas + alertas (e.g., Databricks Workflows + Webhooks)
- Unity Catalog + permissões e governança
