import json
import logging
from dataclasses import asdict, dataclass
from datetime import datetime, timezone


logger = logging.getLogger("event_consumer")


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(message)s",
    )


def log_event(
    event: str,
    *,
    level: int = logging.INFO,
    **context,
) -> None:
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "level": logging.getLevelName(level),
        "event": event,
        **context,
    }

    logger.log(
        level,
        json.dumps(
            record,
            default=str,
        ),
    )


@dataclass
class ConsumerMetrics:
    consumed_records: int = 0
    valid_records: int = 0
    invalid_records: int = 0
    dlq_records: int = 0
    batches_flushed: int = 0
    files_written: int = 0
    rows_written: int = 0
    processing_failures: int = 0

    def snapshot(self) -> dict[str, int]:
        return asdict(self)


def log_metrics(metrics: ConsumerMetrics) -> None:
    log_event(
        "consumer_metrics",
        **metrics.snapshot(),
    )