import time


class MicroBatch:
    def __init__(
        self,
        *,
        max_records: int,
        max_wait_seconds: float,
    ):
        if max_records <= 0:
            raise ValueError("max_records must be greater than 0")

        if max_wait_seconds <= 0:
            raise ValueError(
                "max_wait_seconds must be greater than 0"
            )

        self.max_records = max_records
        self.max_wait_seconds = max_wait_seconds

        self._rows: list[dict[str, object]] = []
        self._next_offsets: dict[tuple[str, int], int] = {}
        self._started_at: float | None = None

    def add(
        self,
        row: dict[str, object],
        *,
        topic: str,
        partition: int,
        offset: int,
    ) -> None:
        if not self._rows:
            self._started_at = time.monotonic()

        self._rows.append(row)

        partition_key = (topic, partition)
        next_offset = offset + 1

        current_next_offset = self._next_offsets.get(partition_key)

        if (
            current_next_offset is None
            or next_offset > current_next_offset
        ):
            self._next_offsets[partition_key] = next_offset

    def should_flush(self) -> bool:
        if not self._rows:
            return False

        if len(self._rows) >= self.max_records:
            return True

        if self._started_at is None:
            return False

        elapsed_seconds = time.monotonic() - self._started_at

        return elapsed_seconds >= self.max_wait_seconds

    def is_empty(self) -> bool:
        return not self._rows

    def rows(self) -> list[dict[str, object]]:
        return list(self._rows)

    def next_offsets(self) -> dict[tuple[str, int], int]:
        return dict(self._next_offsets)

    def clear(self) -> None:
        self._rows.clear()
        self._next_offsets.clear()
        self._started_at = None