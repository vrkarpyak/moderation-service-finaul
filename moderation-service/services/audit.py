import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from observability.tracing import trace_id
from settings import logs_dir

logger = logging.getLogger(__name__)
predictions_log = logs_dir / "predictions.jsonl"


def append_json_line(path: Path, record: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as file:
        file.write(json.dumps(record, ensure_ascii=False) + "\n")


def log_prediction(item_id: int, is_violation: bool, endpoint: str) -> None:
    try:
        append_json_line(
            predictions_log,
            {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "trace_id": trace_id.get(),
                "item_id": item_id,
                "is_violation": is_violation,
                "endpoint": endpoint,
            },
        )
    except OSError:
        logger.exception("could not write prediction audit log")
