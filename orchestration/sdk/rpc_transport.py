"""Small JSON-RPC transport primitives used by the plugin and its tests.

The production adapter can replace ``MockTransport`` with stdio or a socket;
the peer and request bookkeeping are deliberately transport agnostic.
"""

from __future__ import annotations

from collections import deque
from contextlib import nullcontext
from dataclasses import dataclass, field
import itertools
import threading
from typing import Any, Callable, Mapping, Protocol

from xgovernor_sdk.protocol import ProtocolError, RpcErrorCode, RunCancelled, decode, error, result, validate_message


class MessageTransport(Protocol):
    def send(self, message: Mapping[str, Any]) -> None: ...
    def recv(self, timeout: float | None = None) -> dict[str, Any] | None: ...
    def close(self) -> None: ...


class MockTransport:
    """In-memory transport with deterministic injection and inspection."""

    def __init__(self) -> None:
        self._queue: deque[dict[str, Any]] = deque()
        self._condition = threading.Condition()
        self.sent: list[dict[str, Any]] = []
        self._sent_cursor = 0
        self.closed = False

    def send(self, message: Mapping[str, Any]) -> None:
        wire = validate_message(message)
        with self._condition:
            if self.closed:
                raise ConnectionError("transport is closed")
            self.sent.append(wire)
            self._condition.notify_all()

    def take_sent(self, timeout: float | None = None) -> dict[str, Any] | None:
        """Return the next outbound message for a fake peer."""
        with self._condition:
            if not self.sent and not self.closed:
                self._condition.wait(timeout)
            if self._sent_cursor < len(self.sent):
                message = self.sent[self._sent_cursor]
                self._sent_cursor += 1
                return message
            return None

    def inject(self, message: Mapping[str, Any] | str | bytes) -> None:
        wire = decode(message)
        with self._condition:
            if self.closed:
                raise ConnectionError("transport is closed")
            self._queue.append(wire)
            self._condition.notify()

    def recv(self, timeout: float | None = None) -> dict[str, Any] | None:
        with self._condition:
            if not self._queue and not self.closed:
                self._condition.wait(timeout)
            if self._queue:
                return self._queue.popleft()
            return None

    def close(self) -> None:
        with self._condition:
            self.closed = True
            self._condition.notify_all()


@dataclass
class PendingCall:
    request_id: str | int
    method: str
    event: threading.Event = field(default_factory=threading.Event)
    response: dict[str, Any] | None = None


_REQUEST_IDS = itertools.count(1)


class RpcPeer:
    """Request/response multiplexer over a message transport.

    ``call`` sends a request and waits while dispatching notifications through
    ``on_notification``. Tests can inject a response from another thread or
    use ``serve_once`` to implement a tiny fake host.
    """

    def __init__(self, transport: MessageTransport, *, external_dispatch: bool = False,
                 on_notification: Callable[[dict[str, Any]], None] | None = None,
                 identity: tuple[str, str] | None = None) -> None:
        self.transport = transport
        self._identity = identity
        self._inline_lock = threading.Lock()
        self.on_cancel: Callable[[str], None] = self.cancel
        self.external_dispatch = external_dispatch
        self.on_notification = on_notification
        self.permission: Callable[[dict[str, Any]], str] | None = None
        self._ids = _REQUEST_IDS
        self._pending: dict[str | int, PendingCall] = {}
        self._pending_lock = threading.Lock()
        self._cancelled: str | None = None

    def cancel(self, reason: str) -> None:
        """Wake this run's callers without manufacturing responses for pending requests."""
        with self._pending_lock:
            if self._cancelled is None:
                self._cancelled = reason
                for pending in self._pending.values():
                    pending.event.set()

    def _receive(self, timeout: float | None) -> dict[str, Any] | None:
        while self._cancelled is None:
            message = self.transport.recv(timeout)
            if message is None or "method" not in message:
                return message
            self.dispatch(message)
        return None

    def call(self, method: str, params: Mapping[str, Any], *, timeout: float | None = None) -> dict[str, Any]:
        # Only the inline caller reads the stream. Check cancellation after acquiring
        # the lock so queued callers never submit work once that reader has stopped.
        with nullcontext() if self.external_dispatch else self._inline_lock:
            return self._call(method, params, timeout)

    def _call(self, method: str, params: Mapping[str, Any], timeout: float | None) -> dict[str, Any]:
        request_id = next(self._ids)
        request = {"jsonrpc": "2.0", "id": request_id, "method": method, "params": dict(params)}
        validate_message(request)
        pending = PendingCall(request_id, method)
        with self._pending_lock:
            if self._cancelled is not None:
                raise RunCancelled(self._cancelled)
            if self._identity is None and method.startswith("host."):
                self._identity = (params["plugin_id"], params["run_id"])
            self._pending[request_id] = pending
        try:
            self.transport.send(request)
            if self.external_dispatch:
                if not pending.event.wait(timeout):
                    raise TimeoutError(f"timed out waiting for {method}")
                message = pending.response
            else:
                message = self._receive(timeout)
            if message is None:
                if self._cancelled is not None:
                    operation = None
                    if "idempotency_key" in params:
                        operation = {"run_id": params["run_id"], "method": method,
                                     "idempotency_key": params["idempotency_key"]}
                    raise RunCancelled(self._cancelled, operation=operation)
                raise TimeoutError(f"timed out waiting for {method}")
            if message.get("id") != request_id:
                raise ProtocolError(f"unexpected response id: {message.get('id')!r}")
            if message.get("error", {}).get("code") == RpcErrorCode.CANCELLED:
                reason = message["error"]["message"]
                self.on_cancel(reason)
                raise RunCancelled(reason)
            return message
        finally:
            with self._pending_lock:
                self._pending.pop(request_id, None)

    def dispatch(self, message: dict[str, Any]) -> None:
        """Route an incoming request, notification, or response."""
        if "method" in message and "id" in message:
            if message["method"] == "plugin.cancel":
                cancel = message["params"]
                if self._identity != (cancel["plugin_id"], cancel["run_id"]):
                    self.transport.send(error(message["id"], RpcErrorCode.RUN_NOT_FOUND, "Unknown run"))
                    return
                self.on_cancel(cancel["reason"])
                receipt = {"run_id": cancel["run_id"], "status": "cancelling"}
                self.transport.send(result(message["id"], receipt, method="plugin.cancel"))
                return
            if message["method"] != "plugin.permission":
                self.transport.send(error(message["id"], -32601, "Unsupported request"))
                return
            decision = "reject"
            if self.permission is not None:
                try:
                    if self.permission(message["params"]) == "allow":
                        decision = "allow"
                except Exception:
                    pass  # A failed decision must still settle the permission request.
            self.transport.send(result(message["id"], {"decision": decision}, method=message["method"]))
            return
        if "method" in message:
            if self.on_notification: self.on_notification(message)
            return
        request_id = message.get("id")
        with self._pending_lock:
            pending = self._pending.get(request_id)
            if pending is None or pending.event.is_set():
                return
            pending.response = message
            pending.event.set()

    def serve_once(self, handler: Callable[[dict[str, Any]], Mapping[str, Any] | None], *, timeout: float | None = None) -> dict[str, Any] | None:
        message = self.transport.recv(timeout)
        if message is None:
            return None
        if ("method" not in message or "id" not in message or message["method"] == "plugin.permission"
                or (message["method"] == "plugin.cancel" and self._identity is not None)):
            self.dispatch(message)
            return message
        response = handler(message)
        if response is not None:
            self.transport.send(response)
        return message
