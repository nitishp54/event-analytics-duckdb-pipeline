"""Data quality checks and SNS alerting."""

from __future__ import annotations

import json
from typing import Any

import boto3
import structlog

from src.config import Settings
from src.errors import DataQualityError

logger = structlog.get_logger(__name__)


def validate_events(con, settings: Settings) -> dict[str, Any]:
    total = con.execute("SELECT COUNT(*) FROM raw_events").fetchone()[0]
    if total < settings.min_event_count:
        raise DataQualityError(f"Event count {total} below minimum {settings.min_event_count}")

    checks = []
    for column in ["event_type", "user_id", "event_ts"]:
        nulls = con.execute(f"SELECT COUNT(*) FROM raw_events WHERE {column} IS NULL").fetchone()[0]
        rate = nulls / total if total else 0.0
        checks.append({"column": column, "null_rate": rate, "null_count": nulls})
        if rate > settings.max_null_rate:
            raise DataQualityError(f"Null rate exceeded for {column}: {rate:.2%}")

    return {"event_count": total, "checks": checks}


def publish_alert(settings: Settings, subject: str, payload: dict[str, Any]) -> None:
    logger.warning("pipeline_alert", subject=subject, payload=payload)
    if not settings.sns_enabled or not settings.sns_topic_arn:
        return
    client = boto3.client("sns", region_name=settings.aws_region)
    client.publish(TopicArn=settings.sns_topic_arn, Subject=subject[:100], Message=json.dumps(payload, indent=2))
