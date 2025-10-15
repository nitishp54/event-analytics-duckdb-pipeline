# Product Event Analytics Pipeline (DuckDB)

Production **analytics engineering** pipeline for SaaS product telemetry. Ingests JSONL events, transforms with **DuckDB SQL**, validates data quality, and exports **Parquet** marts for BI tools.

**Not a PySpark Amazon reviews pipeline** — this repo uses **DuckDB + SQL analytics** on product events (DAU, funnel, error breakdown), distinct from [amazon-reviews-analytics-pipeline](https://github.com/nitishp54/amazon-reviews-analytics-pipeline).

## Why this repo exists (2025)

2025 trend: **modern analytics stacks** (DuckDB, dbt-style SQL marts, lightweight orchestration) as an alternative to heavy Spark for mid-size event volumes.

## Architecture

```
events.jsonl
    -> DuckDB raw_events
    -> QA gates (null rate, row count)
    -> SQL marts: curated_events, daily_active_users, funnel_daily, error_breakdown
    -> Parquet exports + metrics.json
    -> optional SNS alert on failure
```

## Tech Stack

| Layer | Tools |
|-------|-------|
| Analytics engine | DuckDB, SQL |
| Storage | Parquet (PyArrow) |
| Cloud hooks | boto3 SNS (optional) |
| Config | pydantic-settings |
| Logs | structlog |
| Packaging | Docker |
| Tests | pytest |

## Output marts

| Table | Purpose |
|-------|---------|
| `curated_events` | Normalized events with category |
| `daily_active_users` | DAU by day |
| `funnel_daily` | page_view -> signup -> error counts |
| `error_breakdown` | Error codes by day |

## Getting Started

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env

python -m src.cli --input data/events.jsonl
pytest -q
```

### Docker

```bash
docker compose up --build
```

## Production patterns

- **SQL-first transforms** (dbt-like layering without extra infra)
- **QA before publish** blocks bad runs
- **Structured metrics.json** for orchestrators (Airflow/Step Functions)
- **SNS hook** for operator alerts (disabled locally)

## Suggested GitHub repo name

`event-analytics-duckdb-pipeline`

## License

MIT

## Author

Nitish Pawale · [GitHub](https://github.com/nitishp54) · [LinkedIn](https://www.linkedin.com/in/nitish-sanjay-pawale-/)
