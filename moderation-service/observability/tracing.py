import json
import logging
import re
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from uuid import uuid4

from settings import logs_dir

trace_id = ContextVar("trace_id", default="-")


@contextmanager
def trace(value: str | None):
    # Не отражаем в заголовках и логах управляющие символы или длинные строки.
    current = value if value and re.fullmatch(r"[!-~]{1,128}", value) else uuid4().hex
    token = trace_id.set(current)
    try:
        yield current
    finally:
        trace_id.reset(token)


class JsonFormatter(logging.Formatter):
    def __init__(self, process: str):
        super().__init__()
        self.process = process

    def format(self, record):
        data = {
            "time": datetime.fromtimestamp(record.created, timezone.utc).isoformat(
                timespec="milliseconds"
            ),
            "process": self.process,
            "level": record.levelname,
            "trace_id": trace_id.get(),
            "message": record.getMessage(),
        }
        if record.exc_info:
            data["exception"] = self.formatException(record.exc_info)
        return json.dumps(data, ensure_ascii=False)


def configure_logging(process: str, *, filename: str | None = None):
    logs_dir.mkdir(parents=True, exist_ok=True)
    handler = RotatingFileHandler(
        logs_dir / f"{filename or process}.jsonl",
        maxBytes=10_000_000,
        backupCount=2,
        encoding="utf-8",
    )
    formatter = JsonFormatter(process)
    stream = logging.StreamHandler()
    for output in (handler, stream):
        output.setFormatter(formatter)
    logging.basicConfig(level=logging.INFO, handlers=[handler, stream], force=True)
    logging.getLogger("aiokafka").setLevel(logging.WARNING)
    logging.getLogger("uvicorn.access").disabled = True
    for name in ("uvicorn", "uvicorn.error"):
        log = logging.getLogger(name)
        log.handlers.clear()
        log.propagate = True
