"""DuckDB analytics pipeline for product event streams."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import duckdb
import structlog

from src.config import Settings, get_settings
from src.errors import PipelineError
from src.quality import publish_alert, validate_events

logger = structlog.get_logger(__name__)

TRANSFORM_SQL = """
CREATE OR REPLACE TABLE curated_events AS
SELECT
    event_id,
    user_id,
    event_type,
    CAST(event_ts AS TIMESTAMP) AS event_ts,
    DATE_TRUNC('day', CAST(event_ts AS TIMESTAMP)) AS event_day,
    COALESCE(session_id, 'unknown') AS session_id,
    COALESCE(CAST(properties.error_code AS VARCHAR), '') AS error_code,
    CASE
        WHEN event_type = 'page_view' THEN 'engagement'
        WHEN event_type = 'signup' THEN 'conversion'
        WHEN event_type = 'error' THEN 'reliability'
        ELSE 'other'
    END AS event_category
FROM raw_events;

CREATE OR REPLACE TABLE daily_active_users AS
SELECT event_day, COUNT(DISTINCT user_id) AS dau
FROM curated_events
GROUP BY event_day
ORDER BY event_day;

CREATE OR REPLACE TABLE funnel_daily AS
SELECT
    event_day,
    SUM(CASE WHEN event_type = 'page_view' THEN 1 ELSE 0 END) AS page_views,
    SUM(CASE WHEN event_type = 'signup' THEN 1 ELSE 0 END) AS signups,
    SUM(CASE WHEN event_type = 'error' THEN 1 ELSE 0 END) AS errors
FROM curated_events
GROUP BY event_day
ORDER BY event_day;

CREATE OR REPLACE TABLE error_breakdown AS
SELECT event_day, error_code, COUNT(*) AS error_count
FROM curated_events
WHERE event_type = 'error' AND error_code <> ''
GROUP BY event_day, error_code
ORDER BY event_day, error_count DESC;
"""


def run_pipeline(input_path: str, output_dir: str = "output", settings: Settings | None = None) -> dict:
    settings = settings or get_settings()
    started = datetime.utcnow().isoformat() + "Z"
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)

    try:
        con = duckdb.connect(database=":memory:")
        con.execute(
            f"""
            CREATE TABLE raw_events AS
            SELECT * FROM read_json_auto('{input_path.replace("'", "''")}', format='newline_delimited')
            """
        )

        quality = validate_events(con, settings)
        for statement in TRANSFORM_SQL.strip().split(";"):
            stmt = statement.strip()
            if stmt:
                con.execute(stmt)

        parquet_dir = out / "curated_parquet"
        parquet_dir.mkdir(exist_ok=True)
        con.execute(f"COPY curated_events TO '{str(parquet_dir / 'events.parquet').replace(chr(92), '/')}' (FORMAT PARQUET)")
        con.execute(f"COPY daily_active_users TO '{str(parquet_dir / 'dau.parquet').replace(chr(92), '/')}' (FORMAT PARQUET)")
        con.execute(f"COPY funnel_daily TO '{str(parquet_dir / 'funnel.parquet').replace(chr(92), '/')}' (FORMAT PARQUET)")

        metrics = {
            "started_at": started,
            "finished_at": datetime.utcnow().isoformat() + "Z",
            "pipeline_run_date": settings.pipeline_run_date,
            "quality": quality,
            "daily_active_users": [dict(zip(["event_day", "dau"], row)) for row in con.execute("SELECT * FROM daily_active_users").fetchall()],
            "funnel_daily": [
                dict(zip(["event_day", "page_views", "signups", "errors"], row))
                for row in con.execute("SELECT * FROM funnel_daily").fetchall()
            ],
        }
        report = out / "metrics.json"
        report.write_text(json.dumps(metrics, indent=2, default=str), encoding="utf-8")
        logger.info("pipeline_success", events=quality["event_count"])
        return metrics
    except Exception as exc:
        publish_alert(settings, "Event Analytics Pipeline Failure", {"error": str(exc), "started_at": started})
        raise PipelineError(str(exc)) from exc
