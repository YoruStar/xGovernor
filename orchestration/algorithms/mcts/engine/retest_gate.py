"""Coalesce concurrent retest work for identical parent snapshots.

The first sibling publishes the outcome on the parent before the gate opens.
Later siblings read the recorded evaluation or failure for that revision.
"""

from __future__ import annotations

import threading
from concurrent.futures import Future
from typing import Callable, TypeVar

T = TypeVar("T")


class RetestGate:
    """Single-flight gate keyed by ``(state_id, oracle_version)``."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._inflight: dict[tuple[str, int | None], Future] = {}
        self.computes = 0
        self.coalesced = 0

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {"computes": self.computes, "coalesced": self.coalesced}

    def run(
        self,
        state_id: str,
        version: int | None,
        compute: Callable[[], T],
    ) -> T:
        """Run ``compute`` once per key; concurrent callers share the result."""

        key = (state_id, version)
        with self._lock:
            future = self._inflight.get(key)
            if future is None:
                future = Future()
                self._inflight[key] = future
                owner = True
            else:
                owner = False
                self.coalesced += 1

        if not owner:
            return future.result()

        try:
            value = compute()
            with self._lock:
                self.computes += 1
            future.set_result(value)
            return value
        except BaseException as exc:
            future.set_exception(exc)
            raise
        finally:
            with self._lock:
                self._inflight.pop(key, None)
