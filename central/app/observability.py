import json
import logging

# Identifiers and counts only: never payloads, customer ids or tokens.
LOG_FIELDS = ("job_id", "store_id", "batch_id", "outcome", "events", "entries_inserted", "duration_ms",
              "error_category", "business_date", "status", "cutoff", "close_hash", "closing_seconds",
              "blocking_jobs", "oldest_blocking_job_age_seconds", "retries")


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
