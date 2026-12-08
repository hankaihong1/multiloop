# multiloop API Reference

**[中文版 (Chinese)](API_ZH.md)**

Complete API reference for `multiloop` (`v0.2.0`): a multi-event-loop engine and Go-style concurrency toolkit for Python 3.14t (free-threaded / no-GIL).

- Normative concurrency contract & Undefined Behavior (UB) boundaries: [SEMANTICS.md](SEMANTICS.md)
- Standalone runnable scripts: [examples/README.md](../examples/README.md)

---

## Table of Contents

- [Primitive Selection](#primitive-selection)
- [Core Engine](#core-engine)
- [Top-Level Functions](#top-level-functions)
- [Golang-Style Channels & Multiplexing](#golang-style-channels--multiplexing)
- [Task Management](#task-management)
- [Synchronization & Control Primitives](#synchronization--control-primitives)
- [Exceptions](#exceptions)

---

## Primitive Selection

| Scenario | Recommended API | Key Trait |
|---|---|---|
| Parallel execution across OS worker loops | `EventLoopThreadPool` / `create_pool()` / `run_in_pool()` | Lock-free global queue + work stealing (`pin_to` for worker affinity) |
| Batch pool submission | `pool.submit_many()` / `TaskGroup(pool=pool)` | Batch dispatch; `TaskGroup` adds structured drain & exception aggregation |
| Cross-thread Go-style message passing | `Channel` / `SendChannel` / `ReceiveChannel` (`ch.split()`) | Anti-barging FIFO in Rust; `ReceiveChannel` is strictly read-only |
| Race multiple channels (`select`) | `select_channel(*channels, timeout=..., default=...)` | First ready wins; non-blocking with `default` |
| Structured concurrency nursery | `TaskGroup` (`start_soon` / `start`, `TaskHandle`, `TaskState`, `TaskStatus`) | Exit barrier guarantees all local & pool children finished |
| Cooperative task cancellation & deadlines | `CancelScope`, `fail_after`, `fail_at`, `move_on_after`, `move_on_at` | Pure Rust cancel stack (`sleep`, `wait_cancellable`, `checkpoint`, `current_effective_deadline`) |
| Cascading cross-thread cancellation tree | `AsyncContext` | Tree cancellation for `submit()` and linked `TaskGroup`s |
| Mutual exclusion / shared-read lock | `Lock` / `AsyncRWMutex` | Task-owned (`Lock` non-reentrant; `AsyncRWMutex` writer-preference) |
| Bounded concurrency permits | `Semaphore` / `CapacityLimiter` | Strict FIFO; `CapacityLimiter` supports runtime integer resize & `snapshot()` |
| One-shot sticky broadcast flag | `Event` | Single-shot (`set()` is irreversible; no `clear()`) |
| Predicate condition signaling | `Condition` | Hold paired `Lock` around predicate & `wait()`; `notify()` needs no lock |
| Cyclic N-party round synchronization | `Barrier` / `BarrierWaitResult` | Auto-resets per round; auto-breaks if a waiter cancels mid-round |
| Group completion tracking | `AsyncWaitGroup` | Go `sync.WaitGroup` (`add()` happens-before `wait()`, `track()`, `holding()`) |
| Exactly-once cached initialization | `AsyncOnce` | Single leader executes; cached value or cloned exception shared with followers |
| Structured logging & errors | `get_logger`, `set_log_level`, `MultiloopError` hierarchy | `ChannelClosedError`, `ThreadPoolClosedError`, `TimeoutError`, `WouldBlock` |

---

## Core Engine

### `EventLoopThreadPool`

Multi-event-loop thread pool (`T2` control/submit; returned `asyncio.Future` is `T3`). Each worker OS thread runs an isolated `asyncio` event loop pulling from a shared lock-free `flume` queue with work stealing (or a dedicated local queue when `pin_to` is specified).

```text
EventLoopThreadPool(
    options: PoolOptions | None = None,
    num_threads: int | None = None,
    loop_factory: Callable[[], asyncio.AbstractEventLoop] | None = None,
)
```

- **`num_threads`** (*int | None*): Physical worker threads (`os.cpu_count() or 4` when omitted; must be $\ge 1$).
- **`loop_factory`** (*Callable | None*): Per-worker event loop factory (defaults to `asyncio.new_event_loop`).
- **`options`** (*PoolOptions | None*): Default `num_threads` and `loop_factory` container.

#### Methods & Properties
- **`is_running` -> `bool`**: `True` only while the pool state is `RUNNING` (`False` during `STARTING`, `CLOSING`, `CLOSED`).
- **`num_threads` -> `int`**: Configured worker count.
- **`async start()` -> `None`**: Starts worker threads and dispatchers. Raises `ThreadPoolClosedError` if already closed/aborted.
- **`async close(timeout: float | None = None)` -> `None`**: Stops accepting submissions, drains pending/active tasks up to `timeout` seconds (`None` defaults to `5.0`; `NaN` / `-inf` raise `ValueError`; `+inf` waits indefinitely), then stops loops. Raises `RuntimeError` if called from a pool worker thread. Once closed/aborted, a pool cannot be restarted.
- **`async abort()` -> `None`**: Stops worker loops immediately without draining; unexecuted work fails with `ThreadPoolClosedError`. Raises `RuntimeError` if called from a pool worker thread.
- **`async wait_closed()` -> `None`**: Suspends until shutdown completes (returns immediately if not running).
- **`submit(target, *args, pin_to=None, cancel_scope=None, **kwargs)` -> `asyncio.Future`**: Submits a coroutine function, coroutine object, or sync callable. Captures `contextvars.copy_context()`. `pin_to` selects a worker index `[0, num_threads)` or pool loop. `cancel_scope` binds an unused `CancelScope` exclusively to the remote worker coroutine. Cancelling the returned `Future` does **not** cancel the remote task; use `CancelScope`, `TaskGroup(pool=pool)`, or `AsyncContext`. Raises `ThreadPoolClosedError`, `ValueError` (invalid `pin_to`), `TypeError` (raw `asyncio.Future` target or args passed to a coroutine object), or `RuntimeError` (reused/active `CancelScope`).
- **`submit_many(targets, cancel_scope=None)` -> `list[asyncio.Future]`**: Batch-pushes targets to the global queue in one scheduling cycle. `cancel_scope` is allowed **only** when `len(targets) <= 1` (`ValueError` otherwise).
- **`get_metrics()` -> `dict[str, Any]`**: Point-in-time snapshot with `is_running`, `thread_count`, `completed_tasks`, `active_tasks`, and queue counters.
- **`async with EventLoopThreadPool(...) as pool:`**: Automatic `start()` on entry and `close()` on exit.

---

### `PoolOptions`

Configuration dataclass for `EventLoopThreadPool`:

```text
PoolOptions(
    num_threads: int = 0,
    loop_factory: Callable[[], asyncio.AbstractEventLoop] | None = None,
)
```

`num_threads=0` auto-detects via `os.cpu_count()`.

---

## Top-Level Functions

### `create_pool`

```text
async def create_pool(
    num_threads: int = 0,
    options: PoolOptions | None = None,
    **kwargs: Any,
) -> EventLoopThreadPool
```

Creates and **starts** an `EventLoopThreadPool` (`num_threads=0` auto-detects CPU count).

### `run_in_pool`

```text
async def run_in_pool(coro: Any, *args: Any, num_threads: int = 0, **kwargs: Any) -> Any
```

One-shot convenience helper: creates a pool, submits `coro(*args, **kwargs)`, awaits the result under a dedicated `CancelScope`, and closes the pool cleanly under a shield on exit.

### `checkpoint`

```text
async def checkpoint() -> None
```

Checks the current task's Rust cancel stack (`RawTaskCancelState`) and raises `asyncio.CancelledError` if an active, unshielded scope is cancelled. Level-triggered; never reads or mutates CPython `task.cancelling()`.

### `sleep`

```text
async def sleep(delay: float) -> None
```

Cancellable sleep subscribed to the task's `CancelScope` stack. Use instead of `asyncio.sleep()` inside `CancelScope` / `TaskGroup` tasks so scope cancellation and deadlines wake immediately. `NaN` or `-inf` raise `ValueError`; finite `delay <= 0` executes `await checkpoint()`; `+inf` waits until cancelled.

### `wait_cancellable`

```text
async def wait_cancellable(awaitable: Awaitable[_T]) -> _T
```

Bridges a foreign `asyncio` awaitable (such as `asyncio.sleep` or third-party async I/O) into the current `CancelScope` stack. Cancels and awaits the spawned child future cleanly if an active scope cancels.

```python
async with fail_after(0.05):
    await wait_cancellable(asyncio.sleep(10))
```

### `fail_after`

```text
def fail_after(seconds: float) -> CancelScope
```

Returns a `CancelScope` (`FAIL_AFTER` mode) that raises `multiloop.TimeoutError` on relative deadline expiry (`NaN` / `-inf` raise `ValueError`). External CPython `task.cancel()` still propagates as `asyncio.CancelledError`.

### `move_on_after`

```text
def move_on_after(seconds: float) -> CancelScope
```

Returns a `CancelScope` (`MOVE_ON` mode) that suppresses its own deadline expiry (`scope.cancelled_caught = True`) without swallowing external `task.cancel()` or outer scopes.

### `fail_at`

```text
def fail_at(deadline: float) -> CancelScope
```

Absolute monotonic `loop.time()` deadline equivalent of `fail_after(seconds)`.

### `move_on_at`

```text
def move_on_at(deadline: float) -> CancelScope
```

Absolute monotonic `loop.time()` deadline equivalent of `move_on_after(seconds)`.

### `current_effective_deadline`

```text
def current_effective_deadline() -> float
```

Walks the task's active `CancelScope` stack (stopping at any active `shield=True`) and returns the earliest effective monotonic deadline, or `float("inf")` if none is set.

### `get_logger`

```text
def get_logger(name: str | None = None) -> logging.LoggerAdapter[Any]
```

Returns a structured logger adapter under `"multiloop"` (or `"multiloop.<name>"`) injecting `task_id` and `span` fields.

### `set_log_level`

```text
def set_log_level(level: int) -> None
```

Sets the logging threshold on the root `"multiloop"` logger (e.g., `logging.INFO`).

---

## Golang-Style Channels & Multiplexing

### `Channel`

Cross-thread, anti-barging FIFO channel backed by Rust `RawAsyncChannel` (`parking_lot::Mutex<ChannelState>`). `maxsize == 0` creates an unbounded channel; `maxsize < 0` raises `ValueError`; `bool` or non-`int` raises `TypeError`.

```text
Channel(maxsize: int = 0)
```

- **`async send(item: Any, timeout: float | None = None)` -> `None`**: Sends `item`, suspending if full. `NaN` / `-inf` timeouts raise `ValueError` upfront; closed raises `ChannelClosedError`; expiry raises `TimeoutError`.
- **`send_sync(item: Any, timeout: float | None = None)` -> `None`**: Blocking send for non-event-loop OS threads (raises `RuntimeError` if called on a running event loop thread).
- **`async recv(timeout: float | None = None)` -> `Any`**: Receives an item (`ChannelClosedError` once closed and drained; `TimeoutError` on expiry).
- **`recv_sync(timeout: float | None = None)` -> `Any`**: Blocking receive for non-event-loop OS threads (raises `RuntimeError` if called on a running event loop thread).
- **`try_send(item: Any)` -> `bool`**: Non-blocking send; returns `False` when full or when putters are queued (`ChannelClosedError` if closed).
- **`try_recv()` -> `Any`**: Non-blocking receive (`WouldBlock` if empty, `ChannelClosedError` if closed and drained).
- **`qsize()` -> `int`**, **`empty()` -> `bool`**, **`full()` -> `bool`**, **`is_closed` -> `bool`**, **`maxsize` -> `int`**: Point-in-time observers.
- **`close()` -> `None`**: Idempotent close; wakes queued `putters` with `ChannelClosedError`, preserves buffered/in-flight items until drained, then wakes remaining `getters` / `select_watchers`.
- **`split()` -> `tuple[SendChannel, ReceiveChannel]`**: Returns lightweight directional views (not reference-counted).
- **`__aiter__()` / `__anext__()`**: Supports `async for item in ch:` until closed and drained.

### `SendChannel`

Send-only directional view (Go `chan<- T` style) over a `Channel`.

- Methods & properties: `send(item, timeout=None)`, `send_sync(item, timeout=None)`, `try_send(item)`, `close()`, `is_closed`, `maxsize`, `full()`, and `async with send_ch:` (auto-closes on exit).

### `ReceiveChannel`

Strictly read-only directional view (Go `<-chan T` style) over a `Channel`. Exposes **no `close()`** method and **no async context manager** (`__aenter__` / `__aexit__`).

- Methods & properties: `recv(timeout=None)`, `recv_sync(timeout=None)`, `try_recv()`, `is_closed`, `empty()`, `qsize()`, and `__aiter__()` / `__anext__()`.

### `select_channel`

```text
async def select_channel(
    *channels: Any,
    timeout: float | None = None,
    default: Any = ...,
) -> Any
```

Go `select`-style multiplexer across multiple `Channel` / `ReceiveChannel` objects (`T2`). Returns `(winning_channel, value)`, or `default` in non-blocking mode.

- Probe phase rotates via a thread-local round-robin index (argument order does **not** grant priority).
- A closed channel with buffered items remains selectable until drained; individually closed-empty channels are ignored until **all** passed channels are closed and empty, raising `ChannelClosedError`.
- Raises `ValueError` on empty channel list, duplicate channel arguments, mixing `timeout` with `default`, or invalid `timeout` (`NaN` / `-inf`). Raises `TimeoutError` on expiry.

---

## Task Management

### `TaskGroup`

Structured concurrency nursery (`T3`, single-use, physically bound to its entering `AbstractEventLoop`). Guarantees every local and pool-dispatched child has physically completed before exiting `async with TaskGroup():`.

```text
TaskGroup(
    name: str | None = None,
    max_concurrency: int | None = None,
    limiter: CapacityLimiter | None = None,
    pool: EventLoopThreadPool | None = None,
)
```

- **`max_concurrency`** (*int | None*): Positive integer (`>= 1`, rejects `bool` / `<= 0` and cannot be combined with `limiter`). Creates an internal `CapacityLimiter`.
- **`limiter`** (*CapacityLimiter | None*): External shared `CapacityLimiter`.
- **`pool`** (*EventLoopThreadPool | None*): Schedules child tasks across worker event loops while keeping structured exit drain and exception aggregation.
- **`start_soon(coro_fn, *args)` -> `TaskHandle`** / **`async start(coro_fn, *args)` -> `TaskHandle`**: Spawn children only while active (`IDLE`, exited, failed, or foreign-loop calls raise `RuntimeError`). `start()` passes a `TaskStatus` as the first argument and waits for `task_status.started()`.
- **`cancel_all()` -> `None`**: Thread-safe (`T1`) cancellation of the group and all active children.
- Child non-cancellation failures cancel siblings and propagate unwrapped (1 failure) or in `BaseExceptionGroup` (multiple). Child `CancelledError` cancels only that child silently.

### `TaskHandle`

Host-loop-bound (**T3**) handle returned by `TaskGroup.start_soon()` and `TaskGroup.start()`. All property reads and `await handle` must execute on the owning `TaskGroup` event loop (`RuntimeError` from foreign loops/threads).

- **`status` -> `TaskState`**: `PENDING`, `STARTED`, or `FINISHED`.
- **`result` -> `Any`**: Task return value (`RuntimeError` before finish, `asyncio.CancelledError` if cancelled).
- **`exception` -> `BaseException | None`**: Raised exception or `None` (`RuntimeError` before finish, `asyncio.CancelledError` if cancelled).
- **`await handle`**: Awaits completion and returns the result (or raises the task's exception).

### `TaskState`

`enum.Enum` for `TaskHandle.status`: `TaskState.PENDING`, `TaskState.STARTED`, `TaskState.FINISHED`.

### `TaskStatus`

Protocol object passed as the first argument to `TaskGroup.start(coro_fn, *args)`.

- **`started()` -> `None`**: Thread-safe (`T1`), single-shot signal unblocking `TaskGroup.start()`. Calling more than once raises `RuntimeError`.

### `CancelScope`

Single-use, task-bound (`T4`) cancellation scope backed by Rust `RawTaskCancelState` without mutating CPython `task.cancelling()`. Must enter and exit strictly LIFO on the same `asyncio.Task` (`RuntimeError` on reuse, cross-task exit, or non-LIFO exit).

```text
CancelScope(deadline: float = float("inf"), shield: bool = False)
```

- **`deadline` -> `float`** (read/write, `T1`): Monotonic `loop.time()` cutoff; assigning reschedules the timer.
- **`shield` -> `bool`** (read/write, `T1`): Blocks outer `CancelScope` cancellations and deadlines (does **not** block external CPython `task.cancel()`).
- **`cancel_called` -> `bool`** (`T1`): `True` once `cancel()` was called or deadline expired.
- **`cancelled_caught` -> `bool`** (`T1`): `True` only when a `MOVE_ON` scope absorbed its own cancellation.
- **`cancel()` -> `None`** (`T1`): Thread-safe idempotent cancellation signal waking the parked waiter via `call_soon_threadsafe`.

---

## Synchronization & Control Primitives

### `Lock`

Task-owned, non-reentrant FIFO async mutex (`T2`). Always prefer `async with lock:` — forgotten `release()` is explicit caller UB with zero dead-owner auto-reaping.

- **`async acquire()`**, **`try_acquire() -> bool`**, **`release()`**: Cross-thread FIFO (`RuntimeError` on same-task re-entry or wrong-task/unlocked `release()`).
- **`locked -> bool`**, **`owner -> asyncio.Task | None`**: Side-effect-free point-in-time observers.

### `Semaphore`

Bounded FIFO counting semaphore (`0 <= borrowed <= max_value`, anonymous permits). `max_value` must be `int >= 0` (rejects `bool` / `< 0`).

- **`async acquire()`** (`T2`), **`try_acquire() -> bool`** (`T1`), **`release()`** (`T1`, raises `ValueError` atomically when `borrowed == 0`).
- **`value -> int`**, **`max_value -> int`**: Point-in-time observers.

### `CapacityLimiter`

Dynamically resizable integer concurrency limiter (`total_tokens: int >= 1`, rejects `bool`, floats, `<= 0`).

- **`async acquire()`** (`T2`), **`try_acquire() -> bool`** (`T1`), **`release()`** (`T1`, raises `ValueError` when `borrowed == 0`).
- **`total_tokens`** (get/set), **`total_capacity`**, **`available_tokens`** (may be negative during shrink deficit), **`available_capacity`** (`max(0, total - borrowed)`), **`borrowed_tokens`**: Point-in-time observers.
- **`snapshot() -> tuple[int, int, int]`**: Atomic `(total_tokens, available_tokens, borrowed_tokens)` read under one lock acquisition.

### `Event`

Single-shot, sticky async broadcast flag (`is_set`, `set()` `T1`; `async wait()` `T2`). Permanently has **no `clear()`**.

### `Condition`

FIFO condition variable paired with a `multiloop.Lock` (`TypeError` if non-`Lock` passed). Hold the lock (`async with cond:`) when reading/mutating predicate state and calling `wait()` / `wait_for(predicate)`. `notify(n=1)` and `notify_all()` are `T1` and do not require holding the lock.

### `Barrier`

Cyclic $N$-party barrier (`parties: int >= 1`, rejects `bool` / `<= 0`). `wait()` returns `BarrierWaitResult`; `abort()` and `reset()` (`T1`) wake waiting peers with `RuntimeError`. Pre-trip cancellation of any waiter automatically transitions `Barrier` into `broken = True` and wakes round peers with `RuntimeError`.

- Properties: `parties -> int`, `broken -> bool`, `n_waiting -> int`.

### `BarrierWaitResult`

Returned by `Barrier.wait()`:

- **`parties -> int`**: Party count for the completed round.
- **`index -> int`**: Arrival index `0 .. parties - 1` (`0` = first arriver, `parties - 1` = tripping party).
- **`is_leader -> bool`**: `True` iff `index == 0`.

### `AsyncContext`

Tree-structured cross-thread cancellation context (`parent`, `is_cancelled`, `cancel()`, `task_group()` `T1`; `submit()` `T2`). `async with ctx:` calls `cancel()` on exit. Cancelling broadcasts immediately without draining raw `submit()` tasks; use `ctx.task_group(pool=pool)` when structured exit drain is required. `ctx.submit()` rejects user-supplied `cancel_scope=` with `TypeError`.

### `AsyncWaitGroup`

Go `sync.WaitGroup` (`add(delta=1)`, `done()` `T1`; `wait()`, `holding()`, `track(coro)` `T2`). Rejects `bool` deltas (`TypeError`) and counter underflow (`RuntimeError`). Positive `add()` calls establishing a non-zero count must **happen-before** `wait()`; use `wg.track(coro)` (eager `add(1)` + `finally: done()`) when launching tracked tasks directly (`wrap()` was removed in `v0.2.0`).

### `AsyncOnce`

Single-execution cached latch (`await once.do(fn, *args, **kwargs)`, `T2`). At most one leader executes `fn`; followers receive the return value or a traceback-stripped clone of any raised exception. If the leader is cancelled, the leader raises `CancelledError` while followers and subsequent callers receive `RuntimeError("AsyncOnce execution was cancelled")`.

### `AsyncRWMutex`

Writer-preference read-write lock (`reader()`, `writer()` `T2`; returned guards `T4`). Multiple concurrent readers (same-task `reader()` is reentrant) or one exclusive writer; queued writers block new non-reentrant readers. Raises `RuntimeError` on writer re-entry, read-to-write upgrade, write-to-read downgrade, wrong-task guard exit, or guard reuse.

---

## Exceptions

### `MultiloopError`

Base exception class (`Exception`) for all `multiloop`-specific errors.

### `ChannelClosedError`

`ChannelClosedError(MultiloopError)` — raised on operations against a closed (or closed and drained) `Channel`.

### `ThreadPoolClosedError`

`ThreadPoolClosedError(MultiloopError, RuntimeError)` — raised when starting or submitting to a closing/closed `EventLoopThreadPool`.

### `TimeoutError`

`TimeoutError(MultiloopError)` — raised by `fail_after`, `fail_at`, `Channel.send`/`recv`, and `select_channel` on timeout expiry.

### `WouldBlock`

`WouldBlock(MultiloopError)` — raised by non-blocking `Channel.try_recv()` when no item is immediately buffered.
