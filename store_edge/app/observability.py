import json
import logging
from collections import Counter

LOG_FIELDS = ("store_id", "terminal_id", "event_id", "outcome")

requests_by_status: Counter[str] = Counter()


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        entry = {"time": self.formatTime(record), "level": record.levelname, "message": record.getMessage()}
        entry.update({field: str(getattr(record, field)) for field in LOG_FIELDS if hasattr(record, field)})
        return json.dumps(entry)


def configure_logging() -> logging.Logger:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logger = logging.getLogger("store_edge")
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False
    return logger
