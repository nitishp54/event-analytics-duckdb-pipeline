from pathlib import Path

from src.pipeline import run_pipeline


def test_pipeline_generates_metrics(tmp_path):
    root = Path(__file__).resolve().parents[1]
    metrics = run_pipeline(str(root / "data" / "events.jsonl"), str(tmp_path / "out"))
    assert metrics["quality"]["event_count"] == 8
    assert (tmp_path / "out" / "metrics.json").exists()
    assert len(metrics["funnel_daily"]) >= 1
