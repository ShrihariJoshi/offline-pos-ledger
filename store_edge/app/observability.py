import json
import logging
from collections import Counter

LOG_FIELDS = ("store_id", "terminal_id", "event_id", "batch_id", "event_count", "attempt_count", "worker_id",
              "duration_ms", "outcome", "error_category")

requests_by_status: Counter[str] = Counter()


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        entry = {"time": self.formatTime(record), "level": record.levelname, "message": record.getMessage()}
        entry.update({field: str(getattr(record, field)) for field in LOG_FIELDS if hasattr(record, field)})
        return json.dumps(entry)


def configure_logging(name: str) -> logging.Logger:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logger = logging.getLogger(name)
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False
    return logger
