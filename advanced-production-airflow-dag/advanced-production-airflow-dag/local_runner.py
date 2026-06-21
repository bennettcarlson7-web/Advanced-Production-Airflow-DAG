from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Callable

BASE_DIR = Path(__file__).parent / "data" / "output"
SOURCES = {
    "customers": [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Linus"}],
    "orders": [{"id": 101, "customer_id": 1, "amount": 125.50}],
    "products": [{"id": 501, "name": "Keyboard", "active": True}],
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def with_retries(function: Callable[[], Any], retries: int = 3) -> Any:
    last_error: Exception | None = None
    for attempt in range(1, retries + 2):
        try:
            return function()
        except Exception as error:
            last_error = error
            logging.warning("Attempt %s failed: %s", attempt, error)
            if attempt == retries + 1:
                raise
    raise last_error or RuntimeError("Unknown execution failure")


def extract(name: str, records: list[dict[str, Any]]) -> Path:
    path = BASE_DIR / "raw" / f"{name}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(records, indent=2), encoding="utf-8")
    logging.info("extract.%s succeeded", name)
    return path


def validate(name: str) -> None:
    path = BASE_DIR / "raw" / f"{name}.json"
    records = json.loads(path.read_text(encoding="utf-8"))
    if not records:
        raise ValueError(f"No records for {name}")
    logging.info("validate.%s succeeded", name)


def transform(name: str) -> None:
    input_path = BASE_DIR / "raw" / f"{name}.json"
    records = json.loads(input_path.read_text(encoding="utf-8"))
    output_path = BASE_DIR / "processed" / f"{name}.json"
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(
            [{**r, "source": name, "processed_at": datetime.now(UTC).isoformat()} for r in records],
            indent=2,
        ),
        encoding="utf-8",
    )
    logging.info("transform.%s succeeded", name)


def load(name: str) -> int:
    input_path = BASE_DIR / "processed" / f"{name}.json"
    records = json.loads(input_path.read_text(encoding="utf-8"))
    output_path = BASE_DIR / "warehouse" / f"{name}.jsonl"
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    logging.info("load.%s succeeded", name)
    return len(records)


def main() -> None:
    logging.info("Starting advanced production pipeline")
    for name, records in SOURCES.items():
        with_retries(lambda n=name, r=records: extract(n, r))
        with_retries(lambda n=name: validate(n))
    for name in SOURCES:
        with_retries(lambda n=name: transform(n))
    total = sum(with_retries(lambda n=name: load(n)) for name in SOURCES)
    metrics = {
        "status": "success",
        "datasets_loaded": len(SOURCES),
        "records_loaded": total,
        "completed_at": datetime.now(UTC).isoformat(),
    }
    metrics_path = BASE_DIR / "metrics" / "latest.json"
    metrics_path.parent.mkdir(parents=True, exist_ok=True)
    metrics_path.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    logging.info("Pipeline completed: %s", metrics)


if __name__ == "__main__":
    main()
