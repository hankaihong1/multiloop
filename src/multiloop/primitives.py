"""Go-style concurrency primitives and high-performance channels for multiloop.

Exposes :class:`Channel`, :func:`select_channel`, :class:`AsyncWaitGroup`,
and :class:`AsyncOnce`.
"""

from __future__ import annotations

import asyncio
import copy
import math
import threading
import time
import warnings
import weakref
from collections.abc import AsyncIterator, Callable, Coroutine, Generator
from contextlib import AbstractAsyncContextManager
from typing import Any, Protocol, Self

from multiloop._cancel import _await_cancellable, _check_not_cancelled, fail_after
from multiloop._rust import _try_import_rust_class
from multiloop.exceptions import ChannelClosedError, TimeoutError, WouldBlock

_CHANNEL_CLOSED_MSG = "Channel is closed"

__all__ = [
    "AsyncOnce",
    "AsyncWaitGroup",
    "Channel",
    "ReceiveChannel",
    "SendChannel",
    "select_channel",
]

_select_tls = threading.local()


def _next_select_index(num_channels: int) -> int:
    idx: int = getattr(_select_tls, "counter", 0)
    _select_tls.counter = idx + 1
    return idx % num_channels


class _RawAsyncChannelProtocol(Protocol):
    """Protocol for the native Rust RawAsyncChannel class."""

    def __init__(self, maxsize: int = ...) -> None: ...
    def close(self) -> None: ...
    def is_closed(self) -> bool: ...
    def is_drained(self) -> bool: ...
    def qsize(self) -> int: ...
    @property
    def maxsize(self) -> int: ...
    def empty(self) -> bool: ...
    def full(self) -> bool: ...
    def try_send(self, item: Any) -> bool: ...
    def send_or_register(self, item: Any, loop: Any, fut: Any) -> int | None: ...
    def try_recv(self) -> Any: ...
    def register_getter_ticket(self, loop: Any, fut: Any) -> tuple[int, Any]: ...
    def claim_get(self, waiter_id: int) -> tuple[bool, Any]: ...
    def cancel_getter(self, waiter_id: int) -> bool: ...
    def register_putter_front(self, loop: Any, fut: Any) -> int: ...
    def cancel_putter(self, waiter_id: int) -> bool: ...
    def claim_put(self, item: Any, waiter_id: int) -> bool: ...
    def register_select_watcher_ticket(
        self, loop: Any, arbiter_fut: Any, channel_weakref: weakref.ReferenceType[Any]
    ) -> int: ...
    def cancel_select_watcher(self, waiter_id: int) -> bool: ...
    def forward_select_wakeup(self) -> None: ...
    def send_sync(self, item: Any, timeout: float | None = ...) -> None: ...
    def recv_sync(self, timeout: float | None = ...) -> Any: ...


class _WaitGroupProtocol(Protocol):
    """Protocol for the native Rust RawAsyncWaitGroup class."""

    def __init__(self) -> None: ...
    def add(self, delta: int) -> int: ...
    def done(self) -> int: ...
    def is_zero(self) -> bool: ...
    def waiter_count(self) -> int: ...
    def register_waiter_ticket(self, loop: Any, fut: Any) -> int | None: ...
    def cancel_waiter_ticket(self, ticket_id: int) -> bool: ...


_RustRawAsyncChannel: type[_RawAsyncChannelProtocol] | None = _try_import_rust_class(
    "multiloop._multiloop_core", "RawAsyncChannel"
)
_RawAsyncWaitGroup: type[_WaitGroupProtocol] | None = _try_import_rust_class(
    "multiloop._multiloop_core", "RawAsyncWaitGroup"
)


def _validate_timeout(timeout: float | None) -> float | None:
    if timeout is None:
        return None
    val = float(timeout)
    if math.isnan(val) or val == float("-inf"):
        raise ValueError("timeout must not be NaN or negative infinity")
    return val


def _forbid_running_event_loop(method: str) -> None:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    raise RuntimeError(
        f"{method}() cannot be called from a running event loop thread; "
        "use async send()/recv() or try_send()/try_recv() instead"
    )


class Channel:
    """High-performance cross-thread channel backed by native Rust state machines.

    Eliminates Python-level lock contention by delegating buffer queueing, FIFO waiting
    state machines, double-checked locking, and cross-thread wakeups directly to the Rust core.

    :param maxsize: Maximum buffer capacity. 0 indicates an unbounded channel; must be >= 0.
    """

    __slots__ = ("__weakref__", "_inner", "_maxsize")

    def __init__(self, maxsize: int = 0) -> None:
        if isinstance(maxsize, bool):
            raise TypeError("maxsize must be an integer >= 0")
        if not isinstance(maxsize, int):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise TypeError("maxsize must be an integer >= 0")
        if maxsize < 0:
            raise ValueError("maxsize must be >= 0")
        self._maxsize = maxsize
        if _RustRawAsyncChannel is None:
            raise RuntimeError("_multiloop_core Rust extension is not compiled.")
        self._inner: Any = _RustRawAsyncChannel(self._maxsize)

    def close(self) -> None:
        """Close the channel, waking all pending senders and receivers with ChannelClosedError."""
        self._inner.close()

    def __repr__(self) -> str:
        return f"<Channel is_closed={self.is_closed}>"

    @property
    def is_closed(self) -> bool:
        """Return True if the channel is closed."""
        return bool(self._inner.is_closed())

    def _is_drained(self) -> bool:
        return bool(self._inner.is_drained())

    def try_send(self, item: Any) -> bool:
        """Non-blocking send. Return True if the item was enqueued, False if full.

        :param item: The item to enqueue into the channel.
        :returns: ``True`` if sent immediately, ``False`` if the buffer was full.
        :raises ChannelClosedError: If the channel is closed.
        """
        return bool(self._inner.try_send(item))

    def try_recv(self) -> Any:
        """Non-blocking receive. Return the item or raise WouldBlock.

        :returns: The dequeued item.
        :raises WouldBlock: If the channel is empty.
        :raises ChannelClosedError: If the channel is closed and completely drained.
        """
        return self._inner.try_recv()

    def qsize(self) -> int:
        """Return the current number of buffered items."""
        return int(self._inner.qsize())

    @property
    def maxsize(self) -> int:
        """Maximum allowed items in the channel buffer (0 = unbounded)."""
        return self._maxsize

    def empty(self) -> bool:
        """Return True if the channel buffer is currently empty."""
        return bool(self._inner.empty())

    def full(self) -> bool:
        """Return True if the channel buffer is currently full."""
        return bool(self._inner.full())

    async def send(self, item: Any, timeout: float | None = None) -> None:
        """Send an item, suspending if the buffer is full until capacity is available.

        :param item: The item to send.
        :param timeout: Optional maximum seconds to wait before raising TimeoutError.
        :raises ChannelClosedError: If the channel is closed.
        :raises TimeoutError: If timeout expires before buffer space becomes available.
        :raises ValueError: If *timeout* is NaN or negative infinity.
        """
        validated_timeout = _validate_timeout(timeout)
        _check_not_cancelled()
        if self._inner.try_send(item):
            return
        if validated_timeout is not None:
            if validated_timeout <= 0:
                raise TimeoutError("Channel send timed out")
            if not math.isinf(validated_timeout):
                async with fail_after(validated_timeout):
                    await self._send_impl(item)
                return
        await self._send_impl(item)

    async def _send_impl(self, item: Any) -> None:
        _check_not_cancelled()
        if self._inner.try_send(item):
            return
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Any] = loop.create_future()
        waiter_id = self._inner.send_or_register(item, loop, fut)
        if waiter_id is None:
            return

        while True:
            try:
                await _await_cancellable(loop, fut)
            except BaseException:
                self._inner.cancel_putter(waiter_id)
                raise

            if self._inner.claim_put(item, waiter_id):
                return

            fut = loop.create_future()
            waiter_id = self._inner.register_putter_front(loop, fut)

    def send_sync(self, item: Any, timeout: float | None = None) -> None:
        """Synchronously send an item into the channel from a worker or background OS thread.

        :param item: The item to send.
        :param timeout: Maximum seconds to block before raising TimeoutError.
        :raises TimeoutError: If timeout expired before buffer space became available.
        :raises ChannelClosedError: If the channel is closed.
        :raises RuntimeError: If called from a running event loop thread.
        """
        _forbid_running_event_loop("send_sync")
        self._inner.send_sync(item, timeout)

    async def recv(self, timeout: float | None = None) -> Any:
        """Receive an item, suspending until one is available or the channel is closed.

        :param timeout: Optional maximum seconds to wait before raising TimeoutError.
        :returns: The received item.
        :raises ChannelClosedError: If the channel is closed and empty.
        :raises TimeoutError: If timeout expires before an item is received.
        :raises ValueError: If *timeout* is NaN or negative infinity.
        """
        validated_timeout = _validate_timeout(timeout)
        _check_not_cancelled()
        try:
            return self._inner.try_recv()
        except WouldBlock:
            pass
        if validated_timeout is not None:
            if validated_timeout <= 0:
                raise TimeoutError("Channel recv timed out")
            if not math.isinf(validated_timeout):
                async with fail_after(validated_timeout):
                    return await self._recv_impl()
        return await self._recv_impl()

    def recv_sync(self, timeout: float | None = None) -> Any:
        """Synchronously receive an item from the channel from a worker or background OS thread.

        :param timeout: Maximum seconds to block before raising TimeoutError.
        :returns: The dequeued item.
        :raises TimeoutError: If timeout expired before an item became available.
        :raises ChannelClosedError: If the channel is closed and drained.
        :raises RuntimeError: If called from a running event loop thread.
        """
        _forbid_running_event_loop("recv_sync")
        return self._inner.recv_sync(timeout)

    async def _recv_impl(self) -> Any:
        _check_not_cancelled()
        loop: asyncio.AbstractEventLoop | None = None
        while True:
            try:
                return self._inner.try_recv()
            except WouldBlock:
                pass

            if loop is None:
                loop = asyncio.get_running_loop()
            fut: asyncio.Future[Any] = loop.create_future()
            waiter_id, item = self._inner.register_getter_ticket(loop, fut)
            if waiter_id == 0:
                return item

            try:
                await _await_cancellable(loop, fut)
            except BaseException:
                self._inner.cancel_getter(waiter_id)
                raise

            has_item, claimed_item = self._inner.claim_get(waiter_id)
            if has_item:
                return claimed_item

    def _register_select_watcher(
        self, loop: asyncio.AbstractEventLoop, arbiter_fut: asyncio.Future[Any]
    ) -> int | None:
        waiter_id: int = self._inner.register_select_watcher_ticket(
            loop, arbiter_fut, weakref.ref(self)
        )
        return waiter_id if waiter_id > 0 else None

    def _unregister_select_watcher(self, token: Any) -> None:
        if token is not None:
            self._inner.cancel_select_watcher(token)

    def _forward_select_wakeup(self) -> None:
        self._inner.forward_select_wakeup()

    def __aiter__(self) -> AsyncIterator[Any]:
        return self

    async def __anext__(self) -> Any:
        try:
            return await self.recv()
        except ChannelClosedError:
            raise StopAsyncIteration from None

    def split(self) -> tuple[SendChannel, ReceiveChannel]:
        """Split this channel into a (SendChannel, ReceiveChannel) pair for interface segregation."""
        return SendChannel(self), ReceiveChannel(self)


class SendChannel:
    """A send-only view of a :class:`Channel` for interface segregation (Go ``chan<- T`` style)."""

    __slots__ = ("_ch",)

    def __init__(self, ch: Channel) -> None:
        self._ch = ch

    def __repr__(self) -> str:
        return f"<SendChannel is_closed={self.is_closed}>"

    async def send(self, item: Any, timeout: float | None = None) -> None:
        """Send an item into the channel."""
        await self._ch.send(item, timeout=timeout)

    def send_sync(self, item: Any, timeout: float | None = None) -> None:
        """Synchronous blocking send."""
        self._ch.send_sync(item, timeout=timeout)

    def try_send(self, item: Any) -> bool:
        """Non-blocking send."""
        return self._ch.try_send(item)

    def close(self) -> None:
        """Close the underlying channel."""
        self._ch.close()

    @property
    def is_closed(self) -> bool:
        """Return True if the underlying channel is closed."""
        return self._ch.is_closed

    @property
    def maxsize(self) -> int:
        """Maximum capacity of the underlying channel."""
        return self._ch.maxsize

    def full(self) -> bool:
        """Return True if the underlying channel buffer is full."""
        return self._ch.full()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any,
    ) -> None:
        self.close()


class ReceiveChannel:
    """A receive-only view of a :class:`Channel` for interface segregation (Go ``<-chan T`` style)."""

    __slots__ = ("__weakref__", "_ch")

    def __init__(self, ch: Channel) -> None:
        self._ch = ch

    def __repr__(self) -> str:
        return f"<ReceiveChannel is_closed={self.is_closed}>"

    async def recv(self, timeout: float | None = None) -> Any:
        """Receive an item from the channel."""
        return await self._ch.recv(timeout=timeout)

    def recv_sync(self, timeout: float | None = None) -> Any:
        """Synchronously receive an item from the channel from a worker or background OS thread.

        :param timeout: Maximum seconds to block before raising TimeoutError.
        :returns: The dequeued item.
        :raises TimeoutError: If timeout expired before an item became available.
        :raises ChannelClosedError: If the channel is closed and drained.
        """
        return self._ch.recv_sync(timeout=timeout)

    def try_recv(self) -> Any:
        """Non-blocking receive."""
        return self._ch.try_recv()

    @property
    def is_closed(self) -> bool:
        """Return True if the underlying channel is closed."""
        return self._ch.is_closed

    def empty(self) -> bool:
        """Return True if the underlying channel is empty."""
        return self._ch.empty()

    def qsize(self) -> int:
        """Number of items currently buffered in the underlying channel."""
        return self._ch.qsize()

    def _is_drained(self) -> bool:
        return self._ch._is_drained()

    def _register_select_watcher(
        self, loop: asyncio.AbstractEventLoop, arbiter_fut: asyncio.Future[Any]
    ) -> int | None:
        waiter_id: int = self._ch._inner.register_select_watcher_ticket(
            loop, arbiter_fut, weakref.ref(self)
        )
        return waiter_id if waiter_id > 0 else None

    def _unregister_select_watcher(self, token: Any) -> None:
        if token is not None:
            self._ch._inner.cancel_select_watcher(token)

    def _forward_select_wakeup(self) -> None:
        self._ch._inner.forward_select_wakeup()

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> Any:
        try:
            return await self._ch.recv()
        except ChannelClosedError:
            raise StopAsyncIteration from None


_UNSET: Any = object()


async def select_channel(
    *channels: Any,
    timeout: float | None = None,
    default: Any = _UNSET,
) -> Any:
    """Select and receive from the first ready channel among multiple channels (Go select style).

    :param channels: One or more :class:`Channel` instances to monitor.
    :param timeout: Maximum seconds to wait.
    :param default: Optional non-blocking default fallback value.
    :returns: A tuple ``(channel, received_value)``, or ``default`` if non-blocking and empty.
    :raises ValueError: If no channels are passed, duplicate channels are passed,
                        both ``timeout`` and ``default`` are given, or ``timeout`` is invalid.
    :raises TimeoutError: If the operation times out.
    :raises ChannelClosedError: If all monitored channels are closed and drained.
    """
    if not channels:
        raise ValueError("select_channel requires at least one channel")
    if timeout is not None and default is not _UNSET:
        raise ValueError("Cannot specify both timeout and default in select_channel()")
    timeout = _validate_timeout(timeout)

    seen_ids: set[int] = set()
    for ch in channels:
        raw_obj = ch._ch if isinstance(ch, ReceiveChannel) else ch
        obj_id = id(raw_obj)
        if obj_id in seen_ids:
            raise ValueError("Duplicate channels are not allowed in select_channel()")
        seen_ids.add(obj_id)

    _check_not_cancelled()
    loop = asyncio.get_running_loop()
    deadline: float | None = (
        loop.time() + timeout if (timeout is not None and math.isfinite(timeout)) else None
    )

    num_channels = len(channels)
    while True:
        # Phase 1: Fast Probe (try_recv) with round-robin start index for anti-barging fairness
        start_idx = _next_select_index(num_channels) if num_channels > 1 else 0
        for i in range(num_channels):
            ch = channels[(start_idx + i) % num_channels]
            try:
                val = ch.try_recv()
                return ch, val
            except (ChannelClosedError, WouldBlock):
                continue

        if default is not _UNSET:
            return default

        if all(ch._is_drained() for ch in channels):
            raise ChannelClosedError(_CHANNEL_CLOSED_MSG)

        remaining_timeout: float | None = None
        if deadline is not None:
            remaining_timeout = max(0.0, deadline - loop.time())
            if remaining_timeout <= 0:
                raise TimeoutError("select_channel timed out")
        elif timeout is not None and timeout <= 0:
            raise TimeoutError("select_channel timed out")

        # Phase 2: Single-Arbiter Registration
        arbiter_fut: asyncio.Future[Any] = loop.create_future()
        registered_channels: list[tuple[Any, Any]] = []
        consumed_arbiter = False

        try:
            start_reg = (
                (time.perf_counter_ns() ^ id(loop)) % num_channels if num_channels > 1 else 0
            )
            stolen = False
            for i in range(num_channels):
                ch = channels[(start_reg + i) % num_channels]
                token = ch._register_select_watcher(loop, arbiter_fut)
                if token is not None:
                    registered_channels.append((ch, token))
                elif not arbiter_fut.done():
                    try:
                        return ch, ch.try_recv()
                    except WouldBlock:
                        stolen = True
                        break
                    except ChannelClosedError:
                        pass

            if stolen:
                continue

            if all(ch._is_drained() for ch in channels):
                raise ChannelClosedError(_CHANNEL_CLOSED_MSG)

            if remaining_timeout is not None:
                try:
                    async with fail_after(remaining_timeout):
                        ready_ch = await _await_cancellable(loop, arbiter_fut)
                except TimeoutError:
                    raise TimeoutError("select_channel timed out") from None
            else:
                ready_ch = await _await_cancellable(loop, arbiter_fut)

            consumed_arbiter = True
            try:
                return ready_ch, ready_ch.try_recv()
            except (WouldBlock, ChannelClosedError):
                continue
        finally:
            for ch, token in registered_channels:
                ch._unregister_select_watcher(token)
            if not consumed_arbiter:
                if (
                    arbiter_fut.done()
                    and not arbiter_fut.cancelled()
                    and arbiter_fut.exception() is None
                ):
                    unconsumed_ch = arbiter_fut.result()
                    if hasattr(unconsumed_ch, "_forward_select_wakeup"):
                        unconsumed_ch._forward_select_wakeup()
                elif not arbiter_fut.done():
                    arbiter_fut.cancel()


class _TrackedCoroutine(Coroutine[Any, Any, Any]):
    """Coroutine wrapper for AsyncWaitGroup.track that guards against counter leaks."""

    __slots__ = ("_done_called", "_gen", "_stepped", "_target", "_wg")

    def __init__(self, target: Any, wg: AsyncWaitGroup) -> None:
        self._target = target
        self._wg = wg
        self._stepped = False
        self._done_called = False
        self._gen: Generator[Any, None, Any] | None = None

    def _mark_done_once(self) -> None:
        if not self._done_called:
            self._done_called = True
            self._wg.done()

    def _close_target(self) -> None:
        target = self._target
        if target is not None and asyncio.iscoroutine(target):
            target.close()

    def _ensure_gen(self) -> Generator[Any, None, Any]:
        if self._gen is None:
            self._gen = self._run().__await__()
        return self._gen

    async def _run(self) -> Any:
        self._stepped = True
        try:
            if asyncio.iscoroutine(self._target) or asyncio.isfuture(self._target):
                return await self._target
            elif callable(self._target):
                res = self._target()
                if asyncio.iscoroutine(res) or asyncio.isfuture(res):
                    return await res
                return res
            return self._target
        finally:
            self._mark_done_once()

    def send(self, value: Any) -> Any:
        self._stepped = True
        return self._ensure_gen().send(value)

    def throw(self, *args: Any, **kwargs: Any) -> Any:
        if not self._stepped:
            self._stepped = True
            self._close_target()
            try:
                self._mark_done_once()
            except Exception:
                pass
        return self._ensure_gen().throw(*args, **kwargs)

    def close(self) -> None:
        if not self._stepped:
            self._stepped = True
            try:
                self._mark_done_once()
            except Exception:
                pass
        if self._gen is not None:
            self._gen.close()
        self._close_target()

    def __await__(self) -> Generator[Any, None, Any]:
        return self._ensure_gen()

    def __del__(self) -> None:
        # Under Python 3.14t (free-threaded), __del__ runs in an arbitrary GC finalizer thread.
        # Calling self._wg.done() here would risk unpredictable cross-thread re-entrancy and
        # deadlock under PyO3 lock acquisitions. Instead, emit RuntimeWarning to report the leak.
        if not self._stepped and not self._done_called:
            self._stepped = True
            warnings.warn(
                "Tracked coroutine was never awaited; AsyncWaitGroup counter leaked",
                RuntimeWarning,
                stacklevel=2,
            )
            if self._gen is not None:
                self._gen.close()
            if hasattr(self, "_target"):
                self._close_target()


class _WaitGroupHoldingGuard(AbstractAsyncContextManager[None]):
    """Zero-generator RAII async context guard for :meth:`AsyncWaitGroup.holding`."""

    __slots__ = ("_wg",)

    def __init__(self, wg: AsyncWaitGroup) -> None:
        self._wg = wg

    async def __aenter__(self) -> None:
        self._wg.add(1)

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any,
    ) -> None:
        self._wg.done()


class AsyncWaitGroup:
    """Cross-thread WaitGroup for coordinating multiple asynchronous tasks (Go sync.WaitGroup style).

    Coordinates a collection of parallel tasks across one or multiple event-loop threads.
    """

    __slots__ = ("_inner",)

    def __init__(self) -> None:
        if _RawAsyncWaitGroup is None:
            raise RuntimeError("_multiloop_core Rust extension is not compiled.")
        self._inner = _RawAsyncWaitGroup()

    def __repr__(self) -> str:
        return "<AsyncWaitGroup>"

    def add(self, delta: int = 1) -> None:
        """Adjust the internal task counter by ``delta``.

        :param delta: Integer delta to add (can be negative, but counter must not drop below zero).
        :raises TypeError: If ``delta`` is a boolean or not an integer.
        :raises RuntimeError: If delta would drive the counter below zero.
        """
        if isinstance(delta, bool):
            raise TypeError("delta must be an integer")
        if not isinstance(delta, int):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise TypeError("delta must be an integer")
        self._inner.add(delta)

    def done(self) -> None:
        """Decrement the task counter by 1. Wakes all waiters if the counter reaches 0.

        :raises RuntimeError: If done() is called when the counter is already zero.
        """
        self._inner.done()

    def holding(self) -> AbstractAsyncContextManager[None]:
        """RAII async context manager that increments counter on enter and decrements on exit."""
        return _WaitGroupHoldingGuard(self)

    def track(self, coro: Any) -> Any:
        """Wrap a coroutine or callable with leak-safe happens-before tracking.

        :param coro: Coroutine object or callable to track.
        :returns: Tracked coroutine object that decrements counter upon completion.
        :raises TypeError: If coro is not a coroutine, Future, or callable.
        """
        if not (asyncio.iscoroutine(coro) or asyncio.isfuture(coro) or callable(coro)):
            raise TypeError(f"Expected coroutine, Future, or callable, got {type(coro).__name__}")
        self.add(1)
        return _TrackedCoroutine(coro, self)

    async def wait(self) -> None:
        """Suspend execution until the counter reaches zero."""
        _check_not_cancelled()
        if self._inner.is_zero():
            return
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Any] = loop.create_future()
        ticket_id = self._inner.register_waiter_ticket(loop, fut)
        if ticket_id is None:
            return
        try:
            await _await_cancellable(loop, fut)
        except BaseException:
            self._inner.cancel_waiter_ticket(ticket_id)
            raise


_RawAsyncOnce = _try_import_rust_class("multiloop._multiloop_core", "RawAsyncOnce")


def _try_clone_exception_group(
    exc: BaseException,
    memo: dict[int, BaseException],
) -> BaseException | None:
    if not issubclass(type(exc), BaseExceptionGroup):
        return None
    try:
        exc_any: Any = exc
        raw_exceptions: tuple[BaseException, ...] = exc_any.exceptions
        sub_exceptions: list[BaseException] = [
            _clone_exception(sub, memo) for sub in raw_exceptions
        ]
        derived: BaseException = exc_any.derive(sub_exceptions)
        return derived
    except Exception:
        return None


def _clone_exception(
    exc: BaseException,
    _memo: dict[int, BaseException] | None = None,
) -> BaseException:
    """Clone *exc* without live traceback frames while preserving type, args, attributes, and chain.

    Tries :func:`copy.copy` first, then falls back to ``__new__`` + attribute copying so custom
    exception subclasses whose ``__init__`` does not accept ``self.args`` still clone cleanly.
    All cloned nodes have ``__traceback__ = None`` so stored errors never pin stack frames.
    """
    if _memo is None:
        _memo = {}
    exc_id = id(exc)
    if exc_id in _memo:
        return _memo[exc_id]

    cls = type(exc)
    cloned: BaseException | None = _try_clone_exception_group(exc, _memo)
    from_derive = cloned is not None

    if cloned is None:
        try:
            cloned = copy.copy(exc)
        except Exception:
            cloned = None

    if cloned is None:
        try:
            cloned = cls.__new__(cls)
        except Exception:
            try:
                cloned = BaseException.__new__(cls)
            except Exception:
                cloned = None

    if cloned is None:
        tb = exc.__traceback__
        if tb is not None:
            import traceback

            try:
                traceback.clear_frames(tb)
            except Exception:
                pass
        try:
            exc.__traceback__ = None
        except Exception:
            pass
        _memo[exc_id] = exc
        return exc

    _memo[exc_id] = cloned

    if not from_derive:
        try:
            if cloned.args != exc.args:
                cloned.args = exc.args
        except Exception:
            pass

        for base in cls.__mro__:
            slots = base.__dict__.get("__slots__")
            if not slots:
                continue
            slot_names = (slots,) if isinstance(slots, str) else slots
            for slot in slot_names:
                if slot in ("__dict__", "__weakref__") or (
                    slot.startswith("__") and slot.endswith("__")
                ):
                    continue
                attr_name = f"_{base.__name__.lstrip('_')}{slot}" if slot.startswith("__") else slot
                try:
                    val = getattr(exc, attr_name)
                except BaseException:
                    continue
                try:
                    setattr(cloned, attr_name, val)
                except BaseException:
                    pass

    try:
        src_dict: dict[str, Any] | None = getattr(exc, "__dict__", None)
        dst_dict: dict[str, Any] | None = getattr(cloned, "__dict__", None)
        if isinstance(src_dict, dict) and isinstance(dst_dict, dict):
            dst_dict.update(src_dict)
    except BaseException:
        pass

    notes: list[str] | None = getattr(exc, "__notes__", None)
    if isinstance(notes, list):
        try:
            cloned.__notes__ = list(notes)
        except Exception:
            pass

    try:
        cloned.__traceback__ = None
    except Exception:
        pass

    cause = exc.__cause__
    context = exc.__context__
    suppress_context = exc.__suppress_context__
    if cause is not None:
        try:
            cloned.__cause__ = _clone_exception(cause, _memo)
        except Exception:
            pass
    if context is not None:
        try:
            cloned.__context__ = _clone_exception(context, _memo)
        except Exception:
            pass
    try:
        cloned.__suppress_context__ = suppress_context
    except Exception:
        pass

    return cloned


class AsyncOnce:
    """Thread-safe single execution primitive across multiple event loops (Go sync.Once style).

    Guarantees that an initialization routine runs exactly once, even when invoked concurrently
    by many coroutines across different OS threads.
    """

    __slots__ = ("__weakref__", "_raw")

    def __init__(self) -> None:
        if _RawAsyncOnce is None:
            raise RuntimeError("_multiloop_core Rust extension is not compiled.")
        self._raw = _RawAsyncOnce()

    @property
    def _done(self) -> bool:
        return bool(self._raw.is_done())

    def __repr__(self) -> str:
        return f"<AsyncOnce done={self._done}>"

    async def do(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """Execute `fn` if and only if it has never been executed before.

        :param fn: Target callable or coroutine function.
        :param args: Positional arguments passed to `fn`.
        :param kwargs: Keyword arguments passed to `fn`.
        :returns: The result returned by `fn`.
        """
        _check_not_cancelled()
        completed = self._raw.try_get_completed()
        if completed is not None:
            is_exc, val_or_exc = completed
            if is_exc:
                raise _clone_exception(val_or_exc)
            return val_or_exc

        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Any] = loop.create_future()
        status, ticket_id, val_or_exc = self._raw.enter_or_register(loop, fut)

        if status == 2:
            return val_or_exc
        if status == 3:
            raise _clone_exception(val_or_exc)

        if status == 1:
            assert ticket_id is not None
            try:
                await _await_cancellable(loop, fut)
            except BaseException:
                self._raw.cancel_waiter(ticket_id)
                raise
            has_exc, out_val = self._raw.outcome()
            if has_exc:
                raise _clone_exception(out_val)
            return out_val

        res: Any = None
        exc_to_store: BaseException | None = None
        failed = False
        try:
            res = fn(*args, **kwargs)
            if asyncio.iscoroutine(res) or asyncio.isfuture(res):
                res = await res
        except BaseException as e:
            failed = True
            res = None
            try:
                if isinstance(e, asyncio.CancelledError):
                    wrapped = RuntimeError("AsyncOnce execution was cancelled")
                    wrapped.__cause__ = _clone_exception(e)
                    exc_to_store = wrapped
                else:
                    exc_to_store = _clone_exception(e)
            except BaseException:
                try:
                    detail = repr(e)
                except BaseException:
                    detail = "<unprintable>"
                exc_to_store = RuntimeError(
                    f"AsyncOnce execution failed: {type(e).__name__}: {detail}"
                )
            raise
        finally:
            if failed and exc_to_store is None:
                exc_to_store = RuntimeError("AsyncOnce execution failed")
            self._raw.complete(res, exc_to_store)
            del self, fn, args, kwargs

        return res
