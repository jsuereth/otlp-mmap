"""Monotonic burst+interval rate limiter for hot-path Python SDK error logging."""

from __future__ import annotations

import logging
import threading
import time
from typing import Any

DEFAULT_ERROR_LOG_INTERVAL_SECS: float = 5.0
DEFAULT_ERROR_LOG_BURST: int = 5


class RateLimitedLogger:
    """Rate-limiting wrapper around :class:`logging.Logger` modeled on upstream
    OpenTelemetry's ``ThrottlingLogger``.

    Allows an initial burst of ``burst`` log records so distinct simultaneous errors
    surface immediately, then throttles sustained hot-path errors to at most one
    record per ``interval_secs`` while counting suppressed events with minimal overhead.
    """

    __slots__ = (
        "_logger",
        "_interval_secs",
        "_burst",
        "_burst_used",
        "_last_emit",
        "_suppressed",
        "_lock",
    )

    def __init__(
        self,
        logger: logging.Logger,
        *,
        interval_secs: float = DEFAULT_ERROR_LOG_INTERVAL_SECS,
        burst: int = DEFAULT_ERROR_LOG_BURST,
    ) -> None:
        self._logger = logger
        self._interval_secs = max(0.001, float(interval_secs))
        self._burst = max(1, int(burst))
        self._burst_used = 0
        self._last_emit = 0.0
        self._suppressed = 0
        self._lock = threading.Lock()

    def reset_lock_after_fork(self) -> None:
        self._lock = threading.Lock()

    def try_acquire(self) -> int:
        """Returns ``>= 0`` (suppressed count since previous emit) if permitted, else ``-1``."""
        now = time.monotonic()
        with self._lock:
            if self._burst_used < self._burst:
                self._burst_used += 1
                self._last_emit = now
                return 0
            if (now - self._last_emit) >= self._interval_secs:
                self._last_emit = now
                sup = self._suppressed
                self._suppressed = 0
                return sup
            self._suppressed += 1
            return -1

    def exception(self, msg: str, *args: Any) -> None:
        if not self._logger.isEnabledFor(logging.ERROR):
            return
        sup = self.try_acquire()
        if sup < 0:
            return
        if sup > 0:
            self._logger.exception(
                msg + " (suppressed %d similar errors)", *args, sup
            )
        else:
            self._logger.exception(msg, *args)

    def warning(self, msg: str, *args: Any, exc_info: bool = False) -> None:
        if not self._logger.isEnabledFor(logging.WARNING):
            return
        sup = self.try_acquire()
        if sup < 0:
            return
        if sup > 0:
            self._logger.warning(
                msg + " (suppressed %d similar errors)",
                *args,
                sup,
                exc_info=exc_info,
            )
        else:
            self._logger.warning(msg, *args, exc_info=exc_info)

    def debug(self, msg: str, *args: Any, exc_info: bool = False) -> None:
        if not self._logger.isEnabledFor(logging.DEBUG):
            return
        sup = self.try_acquire()
        if sup < 0:
            return
        if sup > 0:
            self._logger.debug(
                msg + " (suppressed %d similar errors)",
                *args,
                sup,
                exc_info=exc_info,
            )
        else:
            self._logger.debug(msg, *args, exc_info=exc_info)
