import argparse
import json

from src.pipeline import run_pipeline


def main() -> None:
    parser = argparse.ArgumentParser(description="DuckDB product event analytics pipeline")
    parser.add_argument("--input", default="data/events.jsonl")
    parser.add_argument("--output", default="output")
    args = parser.parse_args()
    metrics = run_pipeline(args.input, args.output)
    print(json.dumps({"status": "ok", "events": metrics["quality"]["event_count"]}, indent=2))


if __name__ == "__main__":
    main()
