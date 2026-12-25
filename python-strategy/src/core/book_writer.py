"""One thread that writes the book's records, in the order they were queued."""

from __future__ import annotations

import logging
import queue
import threading
import uuid
from collections.abc import Callable
from datetime import UTC, datetime

from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from src.core.notifications import NotificationSink
from src.core.protection_alerts import ProtectionAlert

logger = logging.getLogger(__name__)

_UNREACHABLE = (
    OperationalError,
    InterfaceError,
    PoolTimeoutError,
    RedisConnectionError,
    RedisTimeoutError,
)


def raise_alert(
    sink: NotificationSink | None,
    event_type: str,
    name: str,
    error: Exception | None = None,
) -> None:
    reason = name if error is None else f"{name}: {type(error).__name__}"
    logger.error("%s: %s", event_type, reason, exc_info=error)
    if sink is not None:
        try:
            sink.emit(
                ProtectionAlert(
                    event_id=uuid.uuid4().hex,
                    event_type=event_type,
                    severity="critical",
                    occurred_at=datetime.now(UTC).isoformat(),
                    reason=reason,
                )
            )
        except Exception:
            logger.exception("Alert sink failed: %s: %s", event_type, reason)


class BookWriter:
    """While the store is unreachable a job stays first, so later rows never overtake it.

    Any other error fails that job alone. A job must be safe to run again and
    leaves its own session rolled back.
    """

    def __init__(
        self,
        *,
        notification_sink: NotificationSink | None = None,
        retry_seconds: float = 1.0,
    ) -> None:
        self._sink = notification_sink
        self._retry_seconds = retry_seconds
        self._jobs: queue.Queue[tuple[str, Callable[[], object]] | None] = queue.Queue()
        self._running: str | None = None
        self._lock = threading.Lock()
        self._closing = threading.Event()
        self._thread = threading.Thread(
            target=self._run, name="book-writer", daemon=True
        )
        self._thread.start()

    def put(self, name: str, job: Callable[[], object]) -> None:
        with self._lock:
            if not self._closing.is_set():
                self._jobs.put((name, job))
                return
        raise_alert(self._sink, "book_write_lost", name)

    def close(self, timeout: float | None = None) -> None:
        with self._lock:
            self._closing.set()
            self._jobs.put(None)
        self._thread.join(timeout)
        if self._thread.is_alive():
            with self._jobs.mutex:
                left = [item[0] for item in self._jobs.queue if item is not None]
            for name in [self._running, *left]:
                if name is not None:
                    raise_alert(self._sink, "book_write_lost", name)

    def _run(self) -> None:
        while (item := self._jobs.get()) is not None:
            self._running = item[0]
            self._write(*item)
            self._running = None

    def _write(self, name: str, job: Callable[[], object]) -> None:
        alerted = False
        while True:
            try:
                job()
                return
            except Exception as error:
                lost = isinstance(error, DBAPIError) and error.connection_invalidated
                if not lost and not isinstance(error, _UNREACHABLE):
                    raise_alert(self._sink, "book_write_failed", name, error)
                    return
                if not alerted:
                    alerted = True
                    raise_alert(self._sink, "book_write_waiting", name, error)
                if self._closing.wait(self._retry_seconds):
                    raise_alert(self._sink, "book_write_lost", name, error)
                    return
