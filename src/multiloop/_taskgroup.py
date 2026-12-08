from __future__ import annotations

import asyncio
import enum
import sys
import threading
from typing import TYPE_CHECKING, Any, Self

from multiloop._cancel import MOVE_ON, CancelScope, _await_cancellable, _check_not_cancelled
from multiloop._sync import CapacityLimiter, Event

if TYPE_CHECKING:
    from multiloop.pool import EventLoopThreadPool

__all__ = ["TaskGroup", "TaskHandle", "TaskState", "TaskStatus"]


def _retrieve_task_exception(task: asyncio.Future[Any]) -> None:
    """Consume a finished task's exception so asyncio does not log unretrieved exception warnings.

    Used for orphan tasks cancelled on start_soon after group exit.
    """
    if not task.cancelled():
        task.exception()


class TaskState(enum.Enum):
    """Lifecycle states of a task managed by a :class:`TaskGroup`."""

    PENDING = 0
    STARTED = 1
    FINISHED = 2


class _TGState(enum.IntEnum):
    """Lifecycle states of a TaskGroup."""

    IDLE = 0
    ACTIVE = 1
    DRAINING = 2
    EXITED_CLEAN = 3
    FAILED = 4


class _CancelReason(enum.IntEnum):
    """Source reason initiating TaskGroup cancellation."""

    NONE = 0
    USER_CANCEL_ALL = 1
    CONTEXT_CANCEL = 2
    CHILD_FAILURE = 3


async def _wrap_with_limiter(
    limiter: CapacityLimiter | None,
    coro: Any,
    args: tuple[Any, ...],
) -> Any:
    """Execute *coro* (coroutine object or callable + *args*) optionally under *limiter*.

    Guarantees an unstepped coroutine object is closed if cancelled before first execution step.
    """
    stepped = False
    try:
        if limiter is not None:
            async with limiter:
                _check_not_cancelled()
                if asyncio.iscoroutine(coro):
                    stepped = True
                    return await coro
                stepped = True
                res = coro(*args)
                if asyncio.iscoroutine(res) or asyncio.isfuture(res):
                    return await res
                return res
        _check_not_cancelled()
        if asyncio.iscoroutine(coro):
            stepped = True
            return await coro
        stepped = True
        res = coro(*args)
        if asyncio.iscoroutine(res) or asyncio.isfuture(res):
            return await res
        return res
    finally:
        if not stepped and asyncio.iscoroutine(coro):
            coro.close()


async def _run_local_child(
    child_scope: CancelScope,
    limiter: CapacityLimiter | None,
    coro: Any,
    args: tuple[Any, ...],
) -> Any:
    """Execute a local child task inside its dedicated CancelScope and optional limiter."""
    async with child_scope:
        return await _wrap_with_limiter(limiter, coro, args)


class TaskStatus:
    """Status tracker used with :meth:`TaskGroup.start`.

    Call :meth:`started` once the spawned coroutine has initialized so that
    :meth:`TaskGroup.start` can unblock and return the handle. A child that exits
    without calling :meth:`started` causes :meth:`TaskGroup.start` to raise :class:`RuntimeError`.
    """

    __slots__ = ("_called", "_lock", "_started")

    def __init__(self) -> None:
        self._started: Event = Event()
        self._called = False
        self._lock = threading.Lock()

    def started(self) -> None:
        """Mark the task as started, unblocking :meth:`TaskGroup.start`.

        :raises RuntimeError: If called more than once on the same ``TaskStatus``.
        """
        with self._lock:
            if self._called:
                raise RuntimeError("TaskStatus.started() may only be called once")
            self._called = True
        self._started.set()


class TaskHandle:
    """A handle to a child task spawned inside a :class:`TaskGroup`.

    Physically bound to the host event loop of its creating :class:`TaskGroup` (**T3**).
    Awaiting the handle returns the task's result or raises its exception.
    """

    __slots__ = ("_loop", "_start_event", "_task")

    def __init__(
        self,
        task: asyncio.Future[Any],
        loop: asyncio.AbstractEventLoop | None = None,
    ) -> None:
        self._task: asyncio.Future[Any] = task
        self._loop: asyncio.AbstractEventLoop = loop if loop is not None else task.get_loop()
        self._start_event: Event | None = None

    def _check_host_loop(self) -> asyncio.AbstractEventLoop:
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            raise RuntimeError(
                "TaskHandle must be accessed from the running host event loop that owns its TaskGroup"
            ) from None
        if running is not self._loop:
            raise RuntimeError(
                "TaskHandle is physically bound to its host TaskGroup event loop (T3) "
                "and cannot be accessed or awaited from a foreign loop or thread"
            )
        return running

    @property
    def status(self) -> TaskState:
        """Current lifecycle status of the wrapped task."""
        self._check_host_loop()
        if self._task.done():
            return TaskState.FINISHED
        if self._start_event is not None and self._start_event.is_set():
            return TaskState.STARTED
        return TaskState.PENDING

    @property
    def result(self) -> Any:
        """Return the task result once finished.

        :raises RuntimeError: If the task has not finished yet or called from a foreign loop.
        :raises asyncio.CancelledError: If the task was cancelled.
        """
        self._check_host_loop()
        if not self._task.done():
            raise RuntimeError("Task is not finished")
        if self._task.cancelled():
            raise asyncio.CancelledError()
        return self._task.result()

    @property
    def exception(self) -> BaseException | None:
        """Return the exception if the task failed, or None.

        :raises RuntimeError: If the task has not finished yet or called from a foreign loop.
        :raises asyncio.CancelledError: If the task was cancelled.
        """
        self._check_host_loop()
        if not self._task.done():
            raise RuntimeError("Task is not finished")
        if self._task.cancelled():
            raise asyncio.CancelledError()
        return self._task.exception()

    async def _await_impl(self) -> Any:
        loop = self._check_host_loop()
        _check_not_cancelled()
        if self._task.done():
            return self._task.result()
        wait_fut: asyncio.Future[None] = loop.create_future()

        def _on_done(_f: asyncio.Future[Any]) -> None:
            if not wait_fut.done():
                wait_fut.set_result(None)

        self._task.add_done_callback(_on_done)
        try:
            await _await_cancellable(loop, wait_fut)
        finally:
            self._task.remove_done_callback(_on_done)
        return self._task.result()

    def __await__(self) -> Any:
        return self._await_impl().__await__()


class TaskGroup:
    """An async context manager for structured concurrency (nursery).

    Guarantees that all spawned child tasks finish (or are cleanly cancelled) before
    the context manager block exits. If any child task fails, sibling tasks are automatically
    cancelled and exceptions are aggregated into an exception group.

    Usage::

        async with TaskGroup() as tg:
            h1 = tg.start_soon(worker, "a")
            h2 = tg.start_soon(worker, "b")
        # All child tasks are guaranteed finished here.

    When initialized with an ``EventLoopThreadPool`` (e.g. ``TaskGroup(pool=pool)``),
    child tasks spawned via :meth:`start_soon` or :meth:`start` are distributed across
    the worker threads of the pool while fully preserving structured concurrency guarantees:
    isolated cancellation scopes, automatic sibling cancellation on failure, exception
    group aggregation, and remote drain barrier on context exit.
    """

    __slots__ = (
        "__weakref__",
        "_cancel_reason",
        "_cancel_scope",
        "_cancelled_by_group",
        "_child_cancel_scopes",
        "_children",
        "_children_lock",
        "_consumed",
        "_context_ref",
        "_enter_cancelling",
        "_limiter",
        "_loop",
        "_name",
        "_pool",
        "_pool_done_events",
        "_starting_futures",
        "_state",
        "_wake_fut",
    )

    def __init__(
        self,
        name: str | None = None,
        max_concurrency: int | None = None,
        limiter: CapacityLimiter | None = None,
        pool: EventLoopThreadPool | None = None,
    ) -> None:
        """Initialize a new TaskGroup.

        :param name: Optional human-readable identifier for debugging and logging.
        :param max_concurrency: Optional positive integer constraining maximum concurrent
                                active child tasks via an internal :class:`CapacityLimiter`.
        :param limiter: Optional external :class:`CapacityLimiter` to share concurrency
                        budgets across multiple task groups.
        :param pool: Optional :class:`~multiloop.EventLoopThreadPool` to distribute spawned
                     child tasks across multi-loop worker threads with full structured
                     concurrency invariants (remote drain barrier and cascading cancellation).
        :raises ValueError: If ``max_concurrency`` is non-positive, or if both
                            ``max_concurrency`` and ``limiter`` are specified.
        """
        if max_concurrency is not None:
            if isinstance(max_concurrency, bool):
                raise TypeError("max_concurrency must be an integer >= 1")
            if not isinstance(max_concurrency, int):  # pyright: ignore[reportUnnecessaryIsInstance]
                raise TypeError("max_concurrency must be an integer >= 1")
            if max_concurrency <= 0:
                raise ValueError("max_concurrency must be >= 1")
        if max_concurrency is not None and limiter is not None:
            raise ValueError("Cannot pass both max_concurrency and limiter")
        self._name: str | None = name
        self._pool: EventLoopThreadPool | None = pool
        if limiter is not None:
            self._limiter: CapacityLimiter | None = limiter
        elif max_concurrency is not None:
            self._limiter = CapacityLimiter(max_concurrency)
        else:
            self._limiter = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._children: set[TaskHandle] = set()
        self._child_cancel_scopes: set[CancelScope] = set()
        self._cancelled_by_group: set[asyncio.Future[Any]] = set()
        self._starting_futures: set[asyncio.Future[Any]] = set()
        self._pool_done_events: list[Event] = []
        self._children_lock = threading.Lock()
        self._cancel_scope: CancelScope = CancelScope()
        self._state: _TGState = _TGState.IDLE
        self._cancel_reason: _CancelReason = _CancelReason.NONE
        self._consumed: set[asyncio.Future[Any]] = set()
        self._wake_fut: asyncio.Future[None] | None = None
        self._context_ref: Any = None
        self._enter_cancelling: int = 0

    def _discard_child_scope(self, scope: CancelScope) -> None:
        with self._children_lock:
            self._child_cancel_scopes.discard(scope)

    @staticmethod
    def _wake_waiter(
        wake_fut: asyncio.Future[None] | None,
        loop: asyncio.AbstractEventLoop | None,
    ) -> None:
        if wake_fut is None or loop is None:
            return
        try:
            current = asyncio.get_running_loop()
        except RuntimeError:
            current = None
        if current is loop:
            if not wake_fut.done():
                wake_fut.set_result(None)
        else:

            def _complete_wake() -> None:
                if not wake_fut.done():
                    wake_fut.set_result(None)

            try:
                loop.call_soon_threadsafe(_complete_wake)
            except RuntimeError:
                pass

    def _has_unseen_children(
        self,
        processed: set[asyncio.Future[Any]],
        pending: set[asyncio.Future[Any]],
    ) -> bool:
        with self._children_lock:
            return any(h._task not in processed and h._task not in pending for h in self._children)

    def _on_child_done(self, child_fut: asyncio.Future[Any]) -> None:
        with self._children_lock:
            wake_fut = self._wake_fut
            wake_loop = self._loop
            skip = (
                self._state in (_TGState.DRAINING, _TGState.EXITED_CLEAN, _TGState.FAILED)
                or child_fut in self._consumed
                or child_fut in self._starting_futures
            )
        self._wake_waiter(wake_fut, wake_loop)
        if skip:
            return

        if child_fut.cancelled():
            return
        try:
            exc = child_fut.exception()
        except BaseException:
            return
        if exc is None or isinstance(exc, asyncio.CancelledError):
            return

        with self._children_lock:
            if (
                self._state in (_TGState.DRAINING, _TGState.EXITED_CLEAN, _TGState.FAILED)
                or child_fut in self._consumed
                or child_fut in self._starting_futures
            ):
                return
            self._state = _TGState.FAILED
            if self._cancel_reason == _CancelReason.NONE:
                self._cancel_reason = _CancelReason.CHILD_FAILURE
            for h in self._children:
                if h._task is not child_fut:
                    self._cancelled_by_group.add(h._task)
            scopes = list(self._child_cancel_scopes)

        for s in scopes:
            s.cancel()
        self._cancel_scope.cancel()

    # -- context manager -------------------------------------------------------

    async def __aenter__(self) -> Self:
        loop = asyncio.get_running_loop()
        host_task = asyncio.current_task()
        with self._children_lock:
            if self._state in (_TGState.EXITED_CLEAN, _TGState.FAILED):
                raise RuntimeError("TaskGroup is not reusable after exit")
            if self._state != _TGState.IDLE:
                raise RuntimeError("TaskGroup is already active")
            self._state = _TGState.ACTIVE
            self._loop = loop
            self._enter_cancelling = host_task.cancelling() if host_task is not None else 0
        await self._cancel_scope.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: object,
    ) -> bool | None:
        with self._children_lock:
            if self._state in (_TGState.IDLE, _TGState.ACTIVE):
                self._state = _TGState.DRAINING
        try:
            return await self._aexit_impl(exc_type, exc_val, exc_tb)
        finally:
            with self._children_lock:
                if self._state != _TGState.FAILED:
                    self._state = _TGState.EXITED_CLEAN
                self._wake_fut = None
            self._loop = None
            self._context_ref = None

    def _has_outer_cancellation(self, host_task: asyncio.Task[Any] | None) -> bool:
        state = self._cancel_scope._state
        entry_id = self._cancel_scope._entry_id
        if state is not None and entry_id is not None and state.has_outer_cancellation(entry_id):
            return True
        return host_task is not None and host_task.cancelling() > self._enter_cancelling

    async def _aexit_impl(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: object,
    ) -> bool | None:
        host_task = asyncio.current_task()
        has_outer = self._has_outer_cancellation(host_task)
        internal_scope_cancel = bool(
            exc_val is not None
            and isinstance(exc_val, asyncio.CancelledError)
            and self._cancel_scope.cancel_called
            and not has_outer
        )

        effective_exc_type = None if internal_scope_cancel else exc_type
        effective_exc_val = None if internal_scope_cancel else exc_val

        # Structured concurrency: when the group body raises or cancels,
        # cancel all remaining child tasks before awaiting them.
        pre_cancelled: set[asyncio.Future[Any]] = set()
        if effective_exc_val is not None:
            with self._children_lock:
                remaining = [h._task for h in self._children if not h._task.done()]
                self._cancelled_by_group.update(remaining)
                scopes = list(self._child_cancel_scopes)
            pre_cancelled.update(remaining)
            for s in scopes:
                s.cancel()
            self._cancel_scope.cancel()

        try:
            child_exceptions = await self._wait_children(pre_cancelled)
        except BaseException:
            # Host task received external cancellation or wait error while draining:
            # cancel remaining child scopes and finish draining before propagating.
            with self._children_lock:
                if self._state != _TGState.FAILED:
                    self._state = _TGState.EXITED_CLEAN
                remaining = [h._task for h in self._children if not h._task.done()]
                self._cancelled_by_group.update(remaining)
                scopes = list(self._child_cancel_scopes)
            for s in scopes:
                s.cancel()
            self._cancel_scope.cancel()
            try:
                await self._drain_cancelled_children(remaining)
            finally:
                await self._cancel_scope.__aexit__(*sys.exc_info())
            raise

        has_outer = self._has_outer_cancellation(host_task)

        # External cancellation takes precedence
        if effective_exc_val is not None and isinstance(effective_exc_val, asyncio.CancelledError):
            await self._cancel_scope.__aexit__(exc_type, exc_val, exc_tb)
            return None

        if not child_exceptions:
            with self._children_lock:
                cancel_reason = self._cancel_reason
                self._state = _TGState.EXITED_CLEAN
            if effective_exc_val is not None:
                await self._cancel_scope.__aexit__(exc_type, exc_val, exc_tb)
                return False
            if cancel_reason == _CancelReason.CONTEXT_CANCEL:
                await self._cancel_scope.__aexit__(None, None, None)
                raise asyncio.CancelledError()
            if internal_scope_cancel or cancel_reason == _CancelReason.USER_CANCEL_ALL:
                if not has_outer:
                    self._cancel_scope._mode = MOVE_ON
                return await self._cancel_scope.__aexit__(exc_type, exc_val, exc_tb)
            if not has_outer and self._cancel_scope.cancel_called:
                self._cancel_scope._mode = MOVE_ON
            return await self._cancel_scope.__aexit__(exc_type, exc_val, exc_tb)

        # At least one child task raised a non-cancellation exception
        with self._children_lock:
            self._state = _TGState.FAILED
        self._cancel_scope._mode = MOVE_ON
        try:
            await self._cancel_scope.__aexit__(effective_exc_type, effective_exc_val, exc_tb)
        except asyncio.CancelledError:
            pass

        all_exceptions = list(child_exceptions)
        if effective_exc_val is not None:
            all_exceptions.insert(0, effective_exc_val)

        if len(all_exceptions) == 1:
            raise all_exceptions[0]
        raise BaseExceptionGroup("taskgroup crashed", all_exceptions)

    async def _wait_children(
        self, pre_cancelled: set[asyncio.Future[Any]] | None = None
    ) -> list[BaseException]:
        """Wait for all child tasks to complete via _wake_fut, collecting non-trivial exceptions."""
        exceptions: list[BaseException] = []
        with self._children_lock:
            cancelled_by_scope: set[asyncio.Future[Any]] = (
                set(pre_cancelled or ()) | self._cancelled_by_group
            )
        scope_cancelled = False
        processed: set[asyncio.Future[Any]] = set()
        pending: set[asyncio.Future[Any]] = set()
        loop = asyncio.get_running_loop()
        host_task = asyncio.current_task()

        def cancel_siblings() -> None:
            nonlocal scope_cancelled
            with self._children_lock:
                self._cancelled_by_group.update(pending)
                cancelled_by_scope.update(pending)
                if self._cancel_reason == _CancelReason.NONE:
                    self._cancel_reason = _CancelReason.CHILD_FAILURE
                scopes = list(self._child_cancel_scopes)
            for s in scopes:
                s.cancel()
            self._cancel_scope.cancel()
            scope_cancelled = True

        def collect_one(task: asyncio.Future[Any]) -> None:
            with self._children_lock:
                if task in self._consumed:
                    return
            if task.cancelled():
                return
            task_exc = task.exception()
            if task_exc is None or isinstance(task_exc, asyncio.CancelledError):
                return
            exceptions.append(task_exc)
            if not scope_cancelled:
                cancel_siblings()

        def absorb() -> None:
            if self._cancel_scope.cancel_called and not scope_cancelled:
                cancel_siblings()
            with self._children_lock:
                current = [h._task for h in self._children]
                scopes = list(self._child_cancel_scopes) if scope_cancelled else []
            for s in scopes:
                s.cancel()
            for task in current:
                if task in processed:
                    continue
                if task.done():
                    pending.discard(task)
                    processed.add(task)
                    collect_one(task)
                elif task not in pending:
                    if scope_cancelled:
                        with self._children_lock:
                            self._cancelled_by_group.add(task)
                        cancelled_by_scope.add(task)
                    pending.add(task)

        host_cancelled: asyncio.CancelledError | None = None
        try:
            # Phase 1: Wait unshielded until cancelled or all children complete
            while True:
                absorb()
                if not pending:
                    return exceptions
                if scope_cancelled:
                    break
                wake_fut = loop.create_future()
                with self._children_lock:
                    self._wake_fut = wake_fut
                if any(t.done() for t in pending) or self._has_unseen_children(processed, pending):
                    with self._children_lock:
                        self._wake_fut = None
                    continue
                try:
                    await _await_cancellable(loop, wake_fut)
                except asyncio.CancelledError as c_exc:
                    if (
                        self._has_outer_cancellation(host_task)
                        or not self._cancel_scope.cancel_called
                    ):
                        host_cancelled = c_exc
                    cancel_siblings()
                    break
                finally:
                    with self._children_lock:
                        if self._wake_fut is wake_fut:
                            self._wake_fut = None

            # Phase 2: Shielded exit drain while awaiting cancelled children
            async with CancelScope(shield=True):
                while True:
                    absorb()
                    if not pending:
                        break
                    wake_fut = loop.create_future()
                    with self._children_lock:
                        self._wake_fut = wake_fut
                    if any(t.done() for t in pending) or self._has_unseen_children(
                        processed, pending
                    ):
                        with self._children_lock:
                            self._wake_fut = None
                        continue
                    try:
                        await _await_cancellable(loop, wake_fut)
                    except asyncio.CancelledError:
                        continue
                    finally:
                        with self._children_lock:
                            if self._wake_fut is wake_fut:
                                self._wake_fut = None
        finally:
            with self._children_lock:
                self._wake_fut = None
            await self._drain_pool_done_events()

        if host_cancelled is not None and not any(
            not isinstance(e, asyncio.CancelledError) for e in exceptions
        ):
            raise host_cancelled
        return exceptions

    async def _drain_pool_done_events(self) -> None:
        """Wait until all pool worker coroutines have physically executed their finally blocks."""
        with self._children_lock:
            events = list(self._pool_done_events)
        if not events:
            return
        async with CancelScope(shield=True):
            for ev in events:
                while not ev.is_set():
                    try:
                        await ev.wait()
                    except asyncio.CancelledError:
                        continue

    async def _drain_cancelled_children(self, tasks: list[asyncio.Future[Any]]) -> None:
        """Wait for cancelled children to complete before propagating cancellation outwards."""
        loop = asyncio.get_running_loop()
        pending = {t for t in tasks if not t.done()}
        if not pending:
            for t in tasks:
                if t.done():
                    _retrieve_task_exception(t)
            await self._drain_pool_done_events()
            return

        try:
            async with CancelScope(shield=True):
                while pending:
                    pending = {t for t in pending if not t.done()}
                    if not pending:
                        break
                    wake_fut = loop.create_future()
                    with self._children_lock:
                        self._wake_fut = wake_fut
                    if any(t.done() for t in pending):
                        with self._children_lock:
                            self._wake_fut = None
                        continue
                    try:
                        await _await_cancellable(loop, wake_fut)
                    except asyncio.CancelledError:
                        continue
                    finally:
                        with self._children_lock:
                            if self._wake_fut is wake_fut:
                                self._wake_fut = None
        finally:
            with self._children_lock:
                self._wake_fut = None
            for t in tasks:
                if t.done():
                    _retrieve_task_exception(t)
            await self._drain_pool_done_events()

    # -- public API ------------------------------------------------------------

    def start_soon(self, coro_fn: Any, *args: Any) -> TaskHandle:
        """Spawn a child task and return its handle immediately without blocking.

        If a :class:`~multiloop.EventLoopThreadPool` was provided when constructing the
        :class:`TaskGroup`, the task is dispatched to the thread pool with an isolated
        child :class:`~multiloop.CancelScope`, enabling true multi-core physical execution
        while retaining structured concurrency cancellation and exception aggregation.
        Otherwise, the task is scheduled as a local :class:`asyncio.Task` wrapped in its own
        :class:`~multiloop.CancelScope` on the current loop.

        :param coro_fn: Coroutine function or coroutine object to spawn.
        :param args: Arguments to forward to `coro_fn`.
        :returns: A :class:`TaskHandle` referencing the child task.
        :raises RuntimeError: If called after the TaskGroup context has exited, or called
                            from a foreign event loop/thread when not pool-backed.
        """
        current_loop = asyncio.get_running_loop()
        if self._loop is not None and current_loop is not self._loop:
            if asyncio.iscoroutine(coro_fn):
                coro_fn.close()
            raise RuntimeError(
                "TaskGroup is physically scoped to a single event loop and cannot spawn tasks "
                "from a foreign event loop or thread. Use EventLoopThreadPool for cross-loop tasks."
            )

        err_msg: str | None = None
        pre_cancel = False
        child_scope = CancelScope()
        with self._children_lock:
            if self._state == _TGState.IDLE:
                err_msg = (
                    "TaskGroup is not active: enter 'async with tg:' before calling start_soon()"
                )
            elif self._state not in (_TGState.ACTIVE, _TGState.DRAINING):
                err_msg = "TaskGroup is not active: cannot start_soon() after the group exited"
            else:
                pre_cancel = (
                    self._cancel_reason != _CancelReason.NONE or self._cancel_scope.cancel_called
                )
                self._child_cancel_scopes.add(child_scope)
        if err_msg is not None:
            if asyncio.iscoroutine(coro_fn):
                coro_fn.close()
            raise RuntimeError(err_msg)
        if pre_cancel:
            child_scope.cancel()

        limiter = self._limiter
        if self._pool is not None:
            done_event = Event()
            try:
                if limiter is not None:
                    fut = self._pool._submit_with_done_event(
                        _wrap_with_limiter,
                        limiter,
                        coro_fn,
                        args,
                        cancel_scope=child_scope,
                        done_event=done_event,
                    )
                elif asyncio.iscoroutine(coro_fn):
                    fut = self._pool._submit_with_done_event(
                        coro_fn, cancel_scope=child_scope, done_event=done_event
                    )
                else:
                    fut = self._pool._submit_with_done_event(
                        coro_fn, *args, cancel_scope=child_scope, done_event=done_event
                    )
            except BaseException:
                self._discard_child_scope(child_scope)
                if asyncio.iscoroutine(coro_fn):
                    coro_fn.close()
                raise

            def _on_pool_child_done(done_fut: asyncio.Future[Any]) -> None:
                if done_fut.cancelled():
                    child_scope.cancel()
                self._discard_child_scope(child_scope)

            fut.add_done_callback(_on_pool_child_done)
            handle = TaskHandle(fut, current_loop)
            rejected = False
            cancel_now = False
            with self._children_lock:
                if self._state not in (_TGState.ACTIVE, _TGState.DRAINING):
                    rejected = True
                else:
                    self._pool_done_events.append(done_event)
                    cancel_now = (
                        pre_cancel
                        or self._cancel_reason != _CancelReason.NONE
                        or self._cancel_scope.cancel_called
                    )
                    if cancel_now:
                        self._cancelled_by_group.add(fut)
                    self._children.add(handle)
            if rejected:
                child_scope.cancel()
                raise RuntimeError(
                    "TaskGroup is not active: cannot start_soon() after the group exited"
                )
            if cancel_now:
                child_scope.cancel()
            fut.add_done_callback(self._on_child_done)
            return handle

        task = current_loop.create_task(_run_local_child(child_scope, limiter, coro_fn, args))
        task.add_done_callback(lambda _t: self._discard_child_scope(child_scope))
        handle = TaskHandle(task, current_loop)
        rejected = False
        cancel_now = False
        with self._children_lock:
            if self._state not in (_TGState.ACTIVE, _TGState.DRAINING):
                rejected = True
                task.add_done_callback(_retrieve_task_exception)
            else:
                cancel_now = (
                    pre_cancel
                    or self._cancel_reason != _CancelReason.NONE
                    or self._cancel_scope.cancel_called
                )
                if cancel_now:
                    self._cancelled_by_group.add(task)
                self._children.add(handle)
        if rejected:
            child_scope.cancel()
            raise RuntimeError(
                "TaskGroup is not active: cannot start_soon() after the group exited"
            )
        if cancel_now:
            child_scope.cancel()
        task.add_done_callback(self._on_child_done)
        return handle

    async def start(self, coro_fn: Any, *args: Any) -> TaskHandle:
        """Spawn a child task, suspending until the coroutine calls ``task_status.started()``.

        Supports both local event loop tasks and pool-backed cross-loop tasks. When
        executing in a pool, ``task_status.started()`` signals across thread boundaries
        to unblock this method on the caller loop.

        :param coro_fn: Coroutine function expecting a :class:`TaskStatus` as its first parameter.
        :param args: Additional arguments to forward to `coro_fn`.
        :returns: A :class:`TaskHandle` referencing the started child task.
        :raises RuntimeError: If the task exits or crashes before calling `task_status.started()`,
                            or if called before entering or after the TaskGroup has exited.
        """
        current_loop = asyncio.get_running_loop()
        if self._loop is not None and current_loop is not self._loop:
            raise RuntimeError(
                "TaskGroup is physically scoped to a single event loop and cannot spawn tasks "
                "from a foreign event loop or thread. Use EventLoopThreadPool for cross-loop tasks."
            )
        pre_cancel = False
        child_scope = CancelScope()
        with self._children_lock:
            if self._state == _TGState.IDLE:
                raise RuntimeError(
                    "TaskGroup is not active: enter 'async with tg:' before calling start()"
                )
            if self._state not in (_TGState.ACTIVE, _TGState.DRAINING):
                raise RuntimeError("TaskGroup is not active: cannot start() after the group exited")
            pre_cancel = (
                self._cancel_reason != _CancelReason.NONE or self._cancel_scope.cancel_called
            )
            self._child_cancel_scopes.add(child_scope)
        if pre_cancel:
            child_scope.cancel()

        task_status = TaskStatus()
        limiter = self._limiter
        child_args = (task_status, *args)
        done_event: Event | None = None

        if self._pool is not None:
            done_event = Event()
            try:
                if limiter is not None:
                    fut: asyncio.Future[Any] = self._pool._submit_with_done_event(
                        _wrap_with_limiter,
                        limiter,
                        coro_fn,
                        child_args,
                        cancel_scope=child_scope,
                        done_event=done_event,
                    )
                else:
                    fut = self._pool._submit_with_done_event(
                        coro_fn,
                        task_status,
                        *args,
                        cancel_scope=child_scope,
                        done_event=done_event,
                    )
            except BaseException:
                self._discard_child_scope(child_scope)
                raise
        else:
            fut = current_loop.create_task(
                _run_local_child(child_scope, limiter, coro_fn, child_args)
            )

        def _on_start_child_done(done_fut: asyncio.Future[Any]) -> None:
            if self._pool is not None and done_fut.cancelled():
                child_scope.cancel()
            self._discard_child_scope(child_scope)

        fut.add_done_callback(_on_start_child_done)
        handle = TaskHandle(fut, current_loop)
        handle._start_event = task_status._started
        rejected = False
        cancel_now = False
        with self._children_lock:
            if self._state not in (_TGState.ACTIVE, _TGState.DRAINING):
                rejected = True
                if self._pool is None:
                    fut.add_done_callback(_retrieve_task_exception)
            else:
                if done_event is not None:
                    self._pool_done_events.append(done_event)
                cancel_now = (
                    pre_cancel
                    or self._cancel_reason != _CancelReason.NONE
                    or self._cancel_scope.cancel_called
                )
                if cancel_now:
                    self._cancelled_by_group.add(fut)
                self._starting_futures.add(fut)
                self._children.add(handle)
        if rejected:
            child_scope.cancel()
            raise RuntimeError("TaskGroup is not active: cannot start() after the group exited")
        if cancel_now:
            child_scope.cancel()
        fut.add_done_callback(lambda _f: task_status._started.set())
        fut.add_done_callback(self._on_child_done)
        try:
            await task_status._started.wait()
        except BaseException:
            with self._children_lock:
                self._starting_futures.discard(fut)
                if not task_status._called and not fut.done():
                    self._cancelled_by_group.add(fut)
            if not task_status._called and not fut.done():
                child_scope.cancel()
            raise

        with self._children_lock:
            self._starting_futures.discard(fut)

        if fut.done():
            if fut.cancelled():
                if not task_status._called:
                    with self._children_lock:
                        self._consumed.add(fut)
                    raise asyncio.CancelledError()
                return handle

            fut_exc = fut.exception()
            if fut_exc is not None:
                if isinstance(fut_exc, asyncio.CancelledError):
                    if not task_status._called:
                        with self._children_lock:
                            self._consumed.add(fut)
                        raise fut_exc
                    return handle
                with self._children_lock:
                    self._consumed.add(fut)
                    siblings = [
                        h._task for h in self._children if h._task is not fut and not h._task.done()
                    ]
                    self._cancelled_by_group.update(siblings)
                    if self._cancel_reason == _CancelReason.NONE:
                        self._cancel_reason = _CancelReason.CHILD_FAILURE
                    scopes = list(self._child_cancel_scopes)
                for s in scopes:
                    s.cancel()
                raise fut_exc
            if not task_status._called:
                with self._children_lock:
                    self._consumed.add(fut)
                raise RuntimeError("Child exited without calling task_status.started()")
        return handle

    def _cancel_from_context(self) -> None:
        with self._children_lock:
            self._cancel_reason = _CancelReason.CONTEXT_CANCEL
            handles = list(self._children)
            for h in handles:
                self._cancelled_by_group.add(h._task)
            scopes = list(self._child_cancel_scopes)
        for s in scopes:
            s.cancel()
        self._cancel_scope.cancel()

    def cancel_all(self) -> None:
        """Cancel all child tasks safely across threads and event loops via CancelScope."""
        with self._children_lock:
            if self._cancel_reason == _CancelReason.NONE:
                self._cancel_reason = _CancelReason.USER_CANCEL_ALL
            handles = list(self._children)
            for h in handles:
                self._cancelled_by_group.add(h._task)
            scopes = list(self._child_cancel_scopes)
        for s in scopes:
            s.cancel()
        self._cancel_scope.cancel()
