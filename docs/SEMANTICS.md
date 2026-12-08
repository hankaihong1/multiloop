# multiloop Concurrency Semantics Contract

**[中文版 (Chinese)](SEMANTICS_ZH.md)**

> **Normative Contract for Callers, Reviewers, and Contributors (`v0.2.0`).**
>
> Defines **what every `multiloop` concurrency primitive guarantees** under valid usage, **explicit Undefined Behavior (UB) boundaries**, and **core implementation invariants & contributor checklist**.

---

## Table of Contents

- [1. Global Concurrency Laws](#1-global-concurrency-laws)
- [2. Eight-Dimension Component Contract Template](#2-eight-dimension-component-contract-template)
- [3. Component Semantic Contracts](#3-component-semantic-contracts)
  - [3.1 Cancellation Primitives (`CancelScope`, `fail_after`, `fail_at`, `move_on_after`, `move_on_at`, `sleep`, `wait_cancellable`, `checkpoint`, `current_effective_deadline`)](#31-cancelscope-fail_after-fail_at-move_on_after-move_on_at-sleep-wait_cancellable-checkpoint-current_effective_deadline)
  - [3.2 Multi-Loop Pool (`EventLoopThreadPool`, `PoolOptions`, `create_pool`, `run_in_pool`)](#32-eventloopthreadpool-pooloptions-create_pool-run_in_pool)
  - [3.3 Structured Concurrency (`TaskGroup`, `TaskHandle`, `TaskState`, `TaskStatus`)](#33-taskgroup-taskhandle-taskstate-taskstatus)
  - [3.4 Cascading Cancellation Tree (`AsyncContext`)](#34-asynccontext)
  - [3.5 Channels & Multiplexing (`Channel`, `SendChannel`, `ReceiveChannel`, `select_channel`)](#35-channel-sendchannel-receivechannel-select_channel)
  - [3.6 Mutual Exclusion (`Lock`)](#36-lock)
  - [3.7 Read-Write Lock (`AsyncRWMutex`)](#37-asyncrwmutex)
  - [3.8 Bounded Semaphore (`Semaphore`)](#38-semaphore)
  - [3.9 Dynamic Capacity Limiter (`CapacityLimiter`)](#39-capacitylimiter)
  - [3.10 Sticky Broadcast Event (`Event`)](#310-event)
  - [3.11 Condition Variable (`Condition`)](#311-condition)
  - [3.12 Cyclic Barrier (`Barrier`, `BarrierWaitResult`)](#312-barrier-barrierwaitresult)
  - [3.13 WaitGroup (`AsyncWaitGroup`)](#313-asyncwaitgroup)
  - [3.14 Single Execution (`AsyncOnce`)](#314-asynconce)
- [4. Audit Triage & Change Governance](#4-audit-triage--change-governance)
- [5. Implementation Invariants & Pre-Change Checklist](#5-implementation-invariants--pre-change-checklist)
- [6. Related Documents](#6-related-documents)

---

## 1. Global Concurrency Laws

All `multiloop` concurrency primitives operate under **Python 3.14t (free-threaded / no-GIL) true multi-core parallelism** across multiple OS threads and isolated `asyncio` event loops. Every primitive obeys six global laws; any violation by a caller enters Undefined Behavior (UB).

### 1.1 Law 1 — Four-Tier Thread/Loop Affinity Taxonomy (`T1` / `T2` / `T3` / `T4`)

Every public API is classified into exactly one of four affinity tiers. Cross-tier misuse is either rejected fail-fast in $O(1)$ with `RuntimeError` or explicitly classified as UB:

| Tier | Name | Allowed Callers & Execution Context | Forbidden Usage (Fail-Fast or UB) |
|---|---|---|---|
| **T1** | Full Cross-Thread Sync + Async Safe | Safe to call synchronously from any OS thread and asynchronously from any event loop (`Channel`, `Event.set`, `AsyncWaitGroup.add/done`, `CancelScope.cancel`, `AsyncContext.cancel`, `Barrier.abort/reset`, `Condition.notify`, `TaskStatus.started`, `TaskGroup.cancel_all`). | Blocking sync methods (`Channel.send_sync`, `Channel.recv_sync`) MUST NOT be called from a running event loop thread (`RuntimeError`). |
| **T2** | Cross-Event-Loop Async Safe | Safe to `await` concurrently from distinct OS threads running independent event loops (`Lock`, `Semaphore`, `CapacityLimiter`, `Event.wait`, `Condition`, `Barrier.wait`, `AsyncWaitGroup.wait`, `AsyncOnce`, `AsyncRWMutex`, `select_channel`, `EventLoopThreadPool` control/submit). | Calling outside an active `asyncio.Task` / running event loop raises `RuntimeError`. Non-async methods obey their explicit T1/T2 rules. |
| **T3** | Single-Event-Loop Physically Bound | Bound to a single owning `asyncio.AbstractEventLoop` (`TaskGroup`, `TaskHandle`, `Future` returned by `EventLoopThreadPool.submit` / `AsyncContext.submit`). | Calling or awaiting from any foreign event loop or OS thread raises `RuntimeError` (fail-fast). |
| **T4** | Single-Task LIFO Stack Bound | Bound to a single active `asyncio.Task` with strict LIFO entry/exit (`CancelScope`, `fail_after`/`move_on_after`/`fail_at`/`move_on_at`, `AsyncRWMutex` read/write guards). | Sharing across tasks, re-entering an already used/active instance, non-LIFO exit, or interleaving manual coroutine `.send()` calls on one task. |

### 1.2 Law 2 — Dual-Track Cancellation Boundary (Route 3 Pure Rust Stack vs CPython `task.cancel()`)

`multiloop` uses a pure Rust per-task cancel stack (`RawTaskCancelState`) to avoid cross-ledger drift with CPython `task.cancelling()`:

1. `CancelScope` drives **`multiloop` cancellation-aware wait points** (`sleep`, `checkpoint`, `wait_cancellable`, `Channel`, `select_channel`, `Lock`, `Semaphore`, `CapacityLimiter`, `Event`, `Condition`, `Barrier`, `AsyncWaitGroup`, `AsyncOnce`, `AsyncRWMutex`, `TaskGroup`, `TaskHandle`, `run_in_pool`) and **never mutates `task.cancelling()`**.
2. Bare `asyncio.*` blocking calls (`asyncio.sleep`, `asyncio.Queue`, `asyncio.Event`, `asyncio.Lock`, `asyncio.wait_for`, `asyncio.gather`, and unbridged `await pool.submit(...)`) do **not** subscribe to `RawTaskCancelState` and are **explicitly NOT protected by `CancelScope`**. Use `multiloop.sleep(...)` or `wait_cancellable(...)`.
3. `CancelScope(shield=True)` shields **outer `CancelScope` cancellations and deadlines only**. It **never** shields external CPython `task.cancel()`.
4. Every scope entry records `enter_cancelling = task.cancelling()` and detects newly arriving external CPython cancellations via `task.cancelling() > enter_cancelling`. External `task.cancel()` always penetrates `MOVE_ON` and `FAIL_AFTER`.

### 1.3 Law 3 — Ownership & Zero Silent Reaping

1. **Task-bound primitives** (`Lock`, `AsyncRWMutex`, `CancelScope`) bind a monotonic 64-bit `task_token`. Wrong-task release or forbidden re-entry raises `RuntimeError` fail-fast.
2. **Zero silent dead-owner reaping**: If a task acquires `Lock` or `AsyncRWMutex` manually (without `async with`) and exits, crashes, or forgets to release, the lock remains held permanently (**permanent deadlock = caller UB**). The library never silently unlocks behind a broken critical section.
3. **Anonymous-token primitives** (`Semaphore`, `CapacityLimiter`, `AsyncWaitGroup`) do not bind task ownership and maintain single-mutex mathematical conservation invariants. Unpaired `acquire`/`release` or `add`/`done` is caller UB.

### 1.4 Law 4 — Upfront Parameter & Timeout Validation

1. Every API accepting `timeout`, `delay`, or `deadline` validates the argument **before** attempting any non-blocking fast path:
   - `NaN` and `-inf` ALWAYS raise `ValueError`.
   - `+inf` and `None` mean unbounded wait.
   - Finite values `<= 0` on blocking operations perform at most one non-blocking attempt; if not immediately satisfied, they raise `multiloop.TimeoutError` (for `sleep(delay <= 0)`, it executes `await checkpoint()`).
2. Negative capacities, token budgets, or party counts ALWAYS raise `ValueError` (never silently clamped to `0`).

### 1.5 Law 5 — Side-Effect-Free Weakly Consistent Observers

1. Diagnostic properties (`locked`, `owner`, `value`, `max_value`, `total_capacity`, `available_capacity`, `total_tokens`, `available_tokens`, `borrowed_tokens`, `qsize`, `empty`, `full`, `is_closed`, `is_set`, `broken`, `n_waiting`, `is_cancelled`, `is_done`, `status`, `get_metrics`) **MUST NOT** mutate primitive state or wake waiters.
2. Point-in-time observers return weakly consistent snapshots for logging/metrics only; check-then-act branching on observer properties (e.g., `if not lock.locked:`) is a caller TOCTOU race (**UB**). Use atomic `try_*` operations or `CapacityLimiter.snapshot()`.

### 1.6 Law 6 — Strict Lock Ordering & Out-of-Lock Callbacks

1. Cross-thread shared mutable state for each native primitive lives under a **single** Rust `parking_lot::Mutex` (never split across dual Python + Rust locks).
2. No code may invoke `loop.call_soon_threadsafe(...)`, user callbacks, `coro.close()`, or acquire another component's lock while holding any Python or Rust lock.
3. When cancellation or lifecycle cascades span layered Python/Rust components, acquisition strictly follows one unidirectional hierarchy, always dropping the outer lock before calling the next layer:

```text
AsyncContext._lock -> (release) -> TaskGroup._children_lock -> (release) -> CancelScope._lock -> (release) -> RawTaskCancelState.state
```

---

## 2. Eight-Dimension Component Contract Template

Every component section in [Section 3](#3-component-semantic-contracts) specifies all eight dimensions below. Any issue or PR must first check Dimension 8 before modifying code.

1. **Affinity Tier & Call Context**: Exact `T1`/`T2`/`T3`/`T4` classification and valid thread/loop/task requirements.
2. **Lifecycle & Ownership**: Single-shot vs reusable, task-bound vs anonymous, view vs owner, and RAII expectations.
3. **Core Concurrency Invariants**: Formal mathematical/state invariants guaranteed to hold unconditionally.
4. **Cancellation Contract**: Behavior under `CancelScope` and external `task.cancel()`, including token/reservation conservation.
5. **Ordering & Fairness**: Exact queuing order (FIFO, anti-barging, writer-preference, round-robin) or explicit lack of fairness guarantees.
6. **Reentrancy, Close & Fault Semantics**: Fail-fast errors, self-deadlock UB, drain behavior, and permanent poisoning rules.
7. **Observers & Snapshot Semantics**: Weakly consistent point-in-time reads vs atomic multi-field snapshots.
8. **Explicit Non-Guarantees (UB / Out of Scope)**: Misuses that `multiloop` deliberately does NOT protect against.

---

## 3. Component Semantic Contracts

### 3.1 `CancelScope`, `fail_after`, `fail_at`, `move_on_after`, `move_on_at`, `sleep`, `wait_cancellable`, `checkpoint`, `current_effective_deadline`

1. **Affinity Tier & Call Context**: `CancelScope` context entry/exit, `sleep`, `wait_cancellable`, `checkpoint`, and `current_effective_deadline` are **T4** (bound to one active `asyncio.Task`). `scope.cancel()`, `scope.deadline` (get/set), `scope.shield` (get/set), `scope.cancel_called`, and `scope.cancelled_caught` are **T1** (thread-safe). `fail_after`, `fail_at`, `move_on_after`, `move_on_at` require a running event loop to read `loop.time()`.
2. **Lifecycle & Ownership**: Single-use, task-bound, strictly LIFO stack entries (`RawTaskCancelState`). Entering an already-entered or previously exited `CancelScope`, exiting out of LIFO order, or exiting from a different task raises `RuntimeError`. Deadline helpers (`fail_*`, `move_on_*`) accept only finite floats or `+inf` (`NaN` / `-inf` raise `ValueError`).
3. **Core Concurrency Invariants**:
   - Level-triggered cancellation: once `scope.cancel()` is called or `deadline` expires, `scope` remains cancelled permanently and interrupts every subsequent `multiloop` wait point while active and unshielded.
   - `shield=True` blocks cancellation and deadline visibility from all outer `CancelScope` entries (`current_effective_deadline()` stops at the innermost active shield).
   - Pure Rust stack never alters CPython `task.cancelling()`.
4. **Cancellation Contract**:
   - `__aexit__` never overrides a normal body completion (`exc_type is None`: completed results stand even if `scope.cancel()` raced concurrently, with `cancelled_caught` remaining `False`); only when `asyncio.CancelledError` unwinds the block does `PLAIN` propagate it, `MOVE_ON` absorb **only** `scope`'s own cancellation (`cancelled_caught = True`), and `FAIL_AFTER` convert **only** `scope`'s own cancellation into `multiloop.TimeoutError` (outer-scope or external `task.cancel()` `CancelledError`s always propagate unchanged).
   - Every `multiloop` suspension point (`_await_cancellable`) re-checks `is_effectively_cancelled()` upon wakeup before returning so same-tick wakeup + timeout/cancellation races raise `CancelledError` and cleanly roll back or forward reservations instead of committing and then failing.
   - Setting `scope.shield = True/False` drops `CancelScope._lock` before calling into Rust so any `call_soon_threadsafe` wakeup happens outside all locks.
5. **Ordering & Fairness**: Stack evaluation is strictly innermost-to-outermost until hitting `shield=True`. Each task holds a single active `parked: Option<WaiterEntry>` slot at any suspension point.
6. **Reentrancy, Close & Fault Semantics**: Re-entering a `CancelScope`, non-LIFO popping, or cross-task `__aexit__` raises `RuntimeError`. `sleep(delay)` with `NaN` or `-inf` raises `ValueError`; `delay <= 0` calls `await checkpoint()`. `wait_cancellable(awaitable)` wraps foreign awaitables via `asyncio.ensure_future`, shields cleanup against double external cancellation via a retry loop until `child` finishes, and preserves outer cancellation/exceptions.
7. **Observers & Snapshot Semantics**: `cancel_called`, `cancelled_caught`, `deadline`, `shield`, and `current_effective_deadline()` reflect instantaneous state; deadline comparison uses monotonic `loop.time()`.
8. **Explicit Non-Guarantees (UB / Out of Scope)**:
   - **Bare `asyncio.*` calls**: `asyncio.sleep`, `asyncio.Queue`, `asyncio.Event`, `asyncio.Lock`, `asyncio.gather`, `asyncio.wait_for`, or unbridged `await pool.submit(...)` ignore `CancelScope` completely.
   - **Shielding CPython `task.cancel()`**: `CancelScope(shield=True)` does NOT shield against external `task.cancel()`.
   - **Manual `.send()` interleaving**: Manually driving multiple `_await_cancellable` coroutines concurrently inside a single `asyncio.Task` overwrites the single `parked` slot (UB).
   - **`wait_cancellable()` with `shield`-using `multiloop` coroutines**: `wait_cancellable` spawns a child `Task` via `ensure_future` and issues CPython `child.cancel()`, detaching the inner coroutine from the parent's `RawTaskCancelState` stack.
   - **Cross-clock deadlines**: `loop.time()` is loop-local; passing one loop's `deadline` to a scope running on another thread's loop is invalid unless clocks share the same monotonic base (`time.monotonic()`).

### 3.2 `EventLoopThreadPool`, `PoolOptions`, `create_pool`, `run_in_pool`

1. **Affinity Tier & Call Context**: `start()`, `close()`, `abort()`, and `wait_closed()` are **T2** async lifecycle methods callable concurrently from arbitrary **external** running event loops (`close()` and `abort()` reject calls from inside the pool's own workers); `submit()` and `submit_many()` are **T2** sync methods callable from running external event loops; `get_metrics()`, `is_running`, and `num_threads` are **T1** sync observers. Returned `asyncio.Future` instances from `submit()` / `submit_many()` are **T3** (physically bound to the submitter's `AbstractEventLoop`).
2. **Lifecycle & Ownership**: Strict monotonic state machine `CREATED -> STARTING -> RUNNING -> CLOSING -> CLOSED`. Pools are single-use (`start()` after `CLOSING`/`CLOSED` raises `ThreadPoolClosedError`). `run_in_pool()` creates a one-shot pool, shields `await pool.close()` on exit, and closes unsubmitted coroutines if cancelled early.
3. **Core Concurrency Invariants**:
   - Unpinned submissions enter the global `flume` queue with work-stealing dispatch; `pin_to=worker_idx` guarantees 100% deterministic routing to worker `worker_idx`'s dedicated local channel (`ValueError` if out of `[0, num_threads)`).
   - `submit()` captures `contextvars.copy_context()` at submission time and runs sync callables directly or awaits coroutine results on the worker loop.
   - `close(timeout=...)` stops accepting new submissions immediately, drains in-flight tasks up to `timeout` (`None` defaults to `5.0` seconds; `float("inf")` waits indefinitely), then performs two-phase loop shutdown and resolves unexecuted items with `ThreadPoolClosedError`.
   - `start()` cancellation cleans up all already-spawned worker threads and transitions cleanly to `CLOSED`; startup failure notifies all concurrent `start()` callers with failure instead of waking them as ready.
4. **Cancellation Contract**:
   - Passing a fresh, unused `CancelScope` to `submit(..., cancel_scope=scope)` attaches that scope exclusively to the remote worker coroutine. `submit_many(..., cancel_scope=scope)` permits `cancel_scope` ONLY when `len(targets) <= 1` (`ValueError` otherwise).
   - Cancelling the caller-side `asyncio.Future` returned by `submit()` does **NOT** cancel the remote worker execution. Use `CancelScope`, `TaskGroup(pool=pool)`, or `AsyncContext`.
5. **Ordering & Fairness**: Work-stealing scheduler (private worker buffer -> global queue under `num_polling` gate -> local pinned channel -> fallback & sibling stealing). FIFO per local pinned channel; no global ordering guarantee across workers.
6. **Reentrancy, Close & Fault Semantics**:
   - Calling `close()` or `abort()` from inside one of the pool's own worker threads raises `RuntimeError` fail-fast (prevents guaranteed self-deadlock).
   - Concurrent `close()` calls serialize behind `CLOSING` and wait on the same shutdown completion event; `abort()` immediately cancels active worker tasks without draining.
   - Submitting after `CLOSING`/`CLOSED`, or before `start()` finishes, raises `ThreadPoolClosedError`. Passing an already-entered or already-used `CancelScope` to `submit()` raises `RuntimeError`.
   - `timeout` in `close(timeout=...)` validates `NaN` / `-inf` -> `ValueError`; `<= 0` triggers immediate timeout shutdown.
7. **Observers & Snapshot Semantics**: `is_running` is `True` ONLY in `RUNNING` (never in `STARTING` or `CLOSING`). `num_threads` and `get_metrics()` are point-in-time snapshots.
8. **Explicit Non-Guarantees (UB / Out of Scope)**:
   - **Cancelling the returned `Future` directly** expecting the worker task to stop (unless orchestrated by `TaskGroup(pool=pool)` or `CancelScope`).
   - **Blocking OS calls / tight CPU loops without yielding** inside worker tasks: cooperative `CancelScope` and `close(timeout=...)` graceful drain cannot interrupt C-level blocking or unyielding Python loops; after timeout, daemon worker threads may remain orphaned.
   - **Sharing caller-loop `asyncio.*` objects** (`asyncio.Lock`, `asyncio.Queue`, `asyncio.Event`) with worker tasks across threads.
   - **Reusing one `CancelScope`** across multiple `submit()` calls or concurrent `start()` + `submit()` races before `await pool.start()` completes.

### 3.3 `TaskGroup`, `TaskHandle`, `TaskState`, `TaskStatus`

1. **Affinity Tier & Call Context**:
   - `TaskGroup` and `TaskHandle` are **T3** (physically bound to the single host `AbstractEventLoop` where `async with tg:` was entered). Calling `start_soon()`, `start()`, or accessing/awaiting `TaskHandle` (`await handle`, `handle.status`, `handle.result`, `handle.exception`) from any other loop or thread raises `RuntimeError` fail-fast.
   - `TaskGroup.cancel_all()` and `TaskStatus.started()` are **T1** (thread-safe across worker threads and loops).
2. **Lifecycle & Ownership**:
   - **Single-use, active-only spawning**: `TaskGroup` transitions monotonically `IDLE -> ACTIVE -> DRAINING -> EXITED_CLEAN | FAILED`. Calling `start_soon()` or `start()` in `IDLE` (before `async with tg:`), `EXITED_CLEAN`, or `FAILED` raises `RuntimeError`. Re-entering an exited or failed `TaskGroup` raises `RuntimeError`.
   - When constructed via `ctx.task_group()`, the `TaskGroup` holds a strong reference to `ctx` while active so intermediate `AsyncContext` nodes cannot be GC'd mid-flight.
3. **Core Concurrency Invariants**:
   - **Structured Concurrency Hard Invariant**: Exiting `async with TaskGroup()` (whether normally, on child failure, on body exception, or on host cancellation) guarantees that **every local and pool child task has physically terminated** before control leaves the `async with` block.
   - In `TaskGroup(pool=pool)` mode, the exit drain barrier waits on worker-side completion signaling rather than trusting caller-side `Future.done()`.
   - When `max_concurrency` or `limiter` is provided, active execution is throttled through `CapacityLimiter` without weakening exit drain or exception aggregation.
4. **Cancellation Contract**:
   - Each child runs in its own isolated `CancelScope`. On the first non-`CancelledError` child exception, host body exception, `cancel_all()`, or `AsyncContext.cancel()`, all sibling `CancelScope`s and the host `CancelScope` are cancelled immediately.
   - A child raising `asyncio.CancelledError` (whether from its own `CancelScope`, external `task.cancel()`, or explicit `raise CancelledError`) cancels ONLY that child silently and never cancels siblings or fails the group.
   - External CPython cancellation is checked via `task.cancelling() > enter_cancelling` and always drains all children under a shield before re-raising `CancelledError`.
5. **Ordering & Fairness**: Unordered concurrent completion; exception ordering in `BaseExceptionGroup` follows completion/collection order (body exception, if any, plus collected child exceptions).
6. **Reentrancy, Close & Fault Semantics**:
   - `TaskStatus.started()` may be called at most once (`RuntimeError` on duplicate call).
   - If `await tg.start(...)` is cancelled while awaiting `task_status.started()`, the unstarted child is cancelled immediately via its `CancelScope`, and the caller's `CancelledError` is never masked by `finally:` blocks.
   - Single non-cancellation exception propagates unwrapped; multiple exceptions aggregate into `BaseExceptionGroup`.
7. **Observers & Snapshot Semantics**: `TaskHandle.status` (`PENDING` / `STARTED` / `FINISHED`), `result`, and `exception` are T3 host-loop point-in-time reads (`result` / `exception` raise `RuntimeError` if not finished, `CancelledError` if cancelled).
8. **Explicit Non-Guarantees (UB / Out of Scope)**:
   - **Cross-loop `TaskHandle` awaiting or spawning**: Pool child tasks calling `tg.start_soon()` on the host `TaskGroup` or `await handle` on a sibling `TaskHandle` are forbidden (fail-fast `RuntimeError`; use `Channel`, `Event`, or `AsyncOnce` for cross-loop coordination).
   - **Mutating private `handle._task`**: Cancelling or touching internal `Future` attributes is unsupported UB.
   - **Child tasks blocking in bare `asyncio.*` calls**: Structured drain must wait until uncancelled/unyielding children finish naturally.

### 3.4 `AsyncContext`

1. **Affinity Tier & Call Context**: `AsyncContext(parent=...)` construction, `parent`, `is_cancelled`, `cancel()`, and `task_group()` are **T1** (thread-safe across OS threads and loops). `submit()` is **T2** (requires a running event loop on the caller side to create the returned `asyncio.Future`, which is **T3** on that loop).
2. **Lifecycle & Ownership**: Monotonic one-way broadcast tree (`active -> cancelled`, irreversible). `async with ctx:` cancels `ctx` on exit (`__aexit__`). Active `TaskGroup`s created by `ctx.task_group()` retain a strong reference until `TaskGroup.__aexit__` completes; cancelled nodes detach from parents to avoid reference cycles.
3. **Core Concurrency Invariants**:
   - `cancel()` is atomic and idempotent: it snapshots children, linked `TaskGroup`s, and tracked worker `CancelScope`s under `self._lock`, **releases `self._lock`**, and then cascades cancellation across all descendants and scopes without lock inversion (Law 6).
   - `task_group()` creates the `TaskGroup`, checks/registers under `self._lock`, and performs any post-cancel propagation **outside** `self._lock`.
   - `submit()` drops `self._lock` before calling `pool.submit()` and closes unsubmitted coroutines outside locks if already cancelled or on argument error.
4. **Cancellation Contract**: Propagates cancellation via `CancelScope`s (for `submit()`) and `TaskGroup._cancel_from_context()` (for `task_group()`). If `ctx` is already cancelled, `submit()` returns an already-cancelled `Future` (closing coroutine targets) and `task_group()` pre-cancels the returned `TaskGroup`.
5. **Ordering & Fairness**: Cancellation broadcast order across siblings/children/groups is unspecified.
6. **Reentrancy, Close & Fault Semantics**: `ctx.submit(pool, target, ...)` rejects a caller-supplied `cancel_scope=` keyword argument with `TypeError` (closing coroutine objects before raising). Multiple `cancel()` calls are no-ops after the first.
7. **Observers & Snapshot Semantics**: `is_cancelled` and `parent` are point-in-time snapshots.
8. **Explicit Non-Guarantees (UB / Out of Scope)**:
   - **Non-structured concurrency**: `ctx.cancel()` and `async with ctx:` exit broadcast cancellation **without waiting** for submitted tasks to terminate. Use `ctx.task_group(pool=pool)` when structured drain is required.
   - **Tasks ignoring Route 3 wait points**: Coroutines blocked in bare `asyncio.*` calls will not abort on `ctx.cancel()`.
   - **Unreferenced intermediate nodes with `AsyncContext(parent=...)` + raw `submit()`**: Dropping every reference to an intermediate `AsyncContext` whose only child is not holding it alive breaks live propagation (keep references to active contexts; active `TaskGroup`s hold their creator strongly).

### 3.5 `Channel`, `SendChannel`, `ReceiveChannel`, `select_channel`

1. **Affinity Tier & Call Context**:
   - `Channel`, `SendChannel`, and `ReceiveChannel` are **T1** for non-blocking (`try_send`, `try_recv`, `close`, observers) and sync methods (`send_sync`, `recv_sync`), EXCEPT **`send_sync` / `recv_sync` MUST NOT be called from a running event loop thread** (`RuntimeError` fail-fast).
   - `send`, `recv`, `__anext__`, and `select_channel` are **T2** (cross-loop async safe inside active `asyncio.Task` / running loop).
2. **Lifecycle & Ownership**:
   - `Channel(maxsize=0)`: `maxsize < 0` raises `ValueError`; `maxsize == 0` is **unbounded** (explicitly distinct from Go unbuffered rendezvous channels); `maxsize > 0` is bounded.
   - `ch.split()` returns `(SendChannel, ReceiveChannel)` as lightweight directional views — **NOT** reference-counted handles.
   - **`ReceiveChannel` has NO `close()` and NO `__aenter__` / `__aexit__`**: it is strictly a read-only view. Only `Channel` and `SendChannel` can close the channel.
3. **Core Concurrency Invariants**:
   - **Strict Message Conservation**: Every successfully sent item is delivered to at most one and eventually at least one receiver before `ChannelClosedError` (zero lost items, zero duplicates).
   - **Bounded Memory Conservation**: For `maxsize > 0`, `buffer.len() + in_flight_getters.len() + in_flight_putters.len() <= maxsize` holds under `ChannelState` mutex.
   - **Anti-Barging FIFO**: While `putters` is non-empty, `try_send` and new fast-path `send` arrivals reject/queue instead of barging ahead of queued senders; while `getters` is non-empty, `try_recv` and fast-path `recv` do not overtake queued getters.
   - **`select_channel`**: Zero message loss via single arbiter `Future` (`arbiter_fut`) and `forward_select_wakeup()` on cancellation; returns `(winning_channel, item)` or `default` on non-blocking poll; ignores individually closed+drained channels until ALL selected channels are closed+drained, then raises `ChannelClosedError`.
4. **Cancellation Contract**:
   - `timeout` is validated upfront before fast paths (`NaN` / `-inf` -> `ValueError`).
   - Cancelling a blocked `send`/`recv`/`select_channel` (via `CancelScope` or `task.cancel()`) removes the `WaiterId` entry or, if a slot/item was already handed over in flight (`in_flight_putters` / `in_flight_getters` / `select`), forwards or returns it safely outside the lock. Target loop closure triggers identical rollback and forwarding.
5. **Ordering & Fairness**:
   - Queued `putters` and `getters` are served strictly FIFO.
   - In `select_channel`, direct `recv()` `getters` have strict priority over `select_watchers`; Phase 1 probes use thread-local round-robin indexing, so argument position confers **no** priority.
6. **Reentrancy, Close & Fault Semantics**:
   - `close()` is idempotent: closes immediately, wakes all queued `putters` with `ChannelClosedError`, allows existing buffered and in-flight items to drain completely, then wakes remaining `getters` / `select_watchers` with `ChannelClosedError`.
   - Sending on a closed channel raises `ChannelClosedError`; `try_recv` on open empty raises `WouldBlock`, and on closed+drained raises `ChannelClosedError`.
   - `select_channel()` with zero channels raises `ValueError`; mixing `timeout` with `default` raises `ValueError`; duplicate channel objects in one `select_channel` call raise `ValueError`.
7. **Observers & Snapshot Semantics**: `is_closed`, `qsize()`, `empty()`, `full()`, `maxsize` are weakly consistent snapshots. Because in-flight handoffs hold capacity without yet sitting in `buffer`, a bounded channel may transiently report `empty() == True` and `full() == True` concurrently.
8. **Explicit Non-Guarantees (UB / Out of Scope)**:
   - **Calling `send_sync` / `recv_sync` on a running event loop thread** (forbidden, fail-fast `RuntimeError`).
   - **`SIGINT` / `Ctrl-C` interruption during `send_sync(..., timeout=None)` / `recv_sync(..., timeout=None)`**: unbounded blocking inside Rust `Condvar::wait` does not poll Python signals.
   - **Reference-counted multi-producer closing**: Closing ANY `SendChannel` closes the shared `Channel` for all producers (coordinate multi-producer close externally with `AsyncWaitGroup` or `TaskGroup`).
   - **Positional priority or lockstep anti-aliasing in `select_channel`**: Drain high-priority channels explicitly with `try_recv()` before `select_channel()`.

### 3.6 `Lock`

1. **Affinity Tier & Call Context**: **T2** (cross-loop async safe). `acquire()`, `try_acquire()`, and `release()` MUST be called from an active `asyncio.Task` (calling outside a task raises `RuntimeError`).
2. **Lifecycle & Ownership**: Reusable, **non-reentrant**, strictly **task-owned** mutual exclusion lock identified by 64-bit `task_token`. Only the task that acquired the lock may call `release()`.
3. **Core Concurrency Invariants**:
   - At most one task holds the lock at any instant (`LockState::Locked` vs `LockState::Unlocked`).
   - Strict FIFO handoff + anti-barging: `try_acquire()` and new fast-path `acquire()` return `False` / queue when waiters are waiting, even if `LockState` is mid-handoff.
4. **Cancellation Contract**: Waiting `acquire()` tasks park under `WaiterId`. If cancelled before waking, the waiter is removed; if cancelled after `release()` already transferred ownership in flight (`ticket_id`), `cancel_waiter()` atomically forwards ownership FIFO to the next live waiter or unlocks if none remain. Closed target loops roll back identically.
5. **Ordering & Fairness**: Strict FIFO across all loops and OS threads.
6. **Reentrancy, Close & Fault Semantics**:
   - Same-task re-entry (`acquire()` or `try_acquire()` while already holding the lock) raises `RuntimeError` immediately.
   - Wrong-task or unlocked `release()` raises `RuntimeError` immediately.
   - **Zero dead-owner reaping**: No weakref/task-done callbacks auto-release `Lock` on task death. Always use `async with lock:`.
7. **Observers & Snapshot Semantics**: `locked` and `owner` are pure read-only, **side-effect-free** point-in-time observers (`owner` returns the weakref-upgraded owning `Task` or `None`).
8. **Explicit Non-Guarantees (UB / Out of Scope)**:
   - **Forgotten `release()` or unguarded exception exit**: Permanently deadlocks all future waiters (**caller UB**).
   - **AB-BA multi-lock cycles** or **parent holding `Lock` while awaiting child task that acquires the same `Lock`** (permanent deadlock = UB).

### 3.7 `AsyncRWMutex`

1. **Affinity Tier & Call Context**: `AsyncRWMutex` (`reader()`, `writer()`) is **T2** (cross-loop async safe inside active `asyncio.Task`). Returned `_ReadLockGuard` and `_WriteLockGuard` context managers are **T4** (bound to the single acquiring `asyncio.Task`, single-use `async with`).
2. **Lifecycle & Ownership**: Reusable lock with single-use guards tracking `(reader_depths, writer_token)`. Guard `__aexit__` verifies the exiting task matches the acquiring `task_token` and rejects unentered/already-exited guards (`RuntimeError`).
3. **Core Concurrency Invariants**:
   - Either `0` writers and `>= 0` readers (`active_readers`, where distinct tasks hold shared read slots and a task may hold reentrant depth `>= 1`), OR `1` exclusive writer and `0` other tasks.
   - **Writer preference**: Whenever `write_waiters` is non-empty, new non-reentrant read acquisitions block behind queued writers so writers are not starved by steady read traffic.
4. **Cancellation Contract**: Cancelled queued readers or writers remove their `WaiterId` entry (and rolled-back in-flight read/write grants invoke unified `prepare_wake_action` / `dispatch_wake_action`). Cancelling the last queued `write_waiter` unblocks queued `read_waiters` immediately.
5. **Ordering & Fairness**: Writer-preference over new readers; queued writers are FIFO; blocked readers release together in a batch once writers drain.
6. **Reentrancy, Close & Fault Semantics**:
   - Same-task `reader()` nesting is **reentrant** (even if writers are queued, to avoid self-deadlock).
   - Same-task `writer()` nesting, reader -> writer upgrade, and writer -> reader downgrade ALL raise `RuntimeError` fail-fast.
   - Wrong-task guard exit or reused guard exit raises `RuntimeError`.
7. **Observers & Snapshot Semantics**: Diagnostic properties (`_readers`, `_writers`, etc.) read atomic single-lock `snapshot()` without side effects.
8. **Explicit Non-Guarantees (UB / Out of Scope)**:
   - **Reader starvation under continuous write load**: Deliberate trade-off of writer-preference semantics.
   - **Cross-task upgrade deadlock**: Task A holding `reader()` while awaiting child Task B acquiring `writer()` deadlocks permanently (UB).
   - **Sharing/reusing guard objects** or **leaking guards without `__aexit__`** (permanent deadlock = UB).

### 3.8 `Semaphore`

1. **Affinity Tier & Call Context**: `acquire()` is **T2** (async in running loop); `try_acquire()` and `release()` are **T1** (thread-safe across OS threads and loops).
2. **Lifecycle & Ownership**: **Strictly Bounded `borrowed` Model**. Anonymous permit counter (no task ownership binding). Constructor requires `max_value >= 0` (`bool` / negative raise `TypeError` / `ValueError`); `Semaphore(0)` is valid as a permanently empty bounded semaphore.
3. **Core Concurrency Invariants**:
   - Single-mutex conservation law: `0 <= borrowed <= max_value` ALWAYS holds (where `borrowed` counts all active acquired permits plus in-flight `granted_tickets`), and `available = max_value - borrowed`.
   - `release()` executes inside ONE `parking_lot::Mutex` acquisition: if `borrowed == 0`, raises `ValueError("Semaphore released too many times")` immediately (even if waiters are waiting or `max_value == 0`); otherwise, either grants a permit to the front waiter (`granted_tickets.insert(w.id)`, `borrowed` stays constant) or decrements `borrowed -= 1`.
4. **Cancellation Contract**: Cancelled waiting `acquire()` calls `cancel_waiter(ticket_id)`. If not yet granted, removes from `waiters`; if already in `granted_tickets`, pops next waiter (moving grant) or decrements `borrowed` under the same mutex. Closed loop triggers identical rollback.
5. **Ordering & Fairness**: Strict FIFO + anti-barging (`try_acquire` and fast-path `acquire` succeed only when `borrowed < max_value && waiters.is_empty()`).
6. **Reentrancy, Close & Fault Semantics**: No `close()` method. Excessive `release()` (`borrowed == 0`) raises `ValueError` deterministically without TOCTOU or capacity breach.
7. **Observers & Snapshot Semantics**: `value` (`max_value - borrowed`) and `max_value` are point-in-time single-lock reads.
8. **Explicit Non-Guarantees (UB / Out of Scope)**:
   - **Permit leakage**: Forgetting `release()` or omitting `async with sem:` permanently consumes capacity (UB).
   - **Wrong-task `release()` while another task holds a permit**: Because permits are anonymous, `Semaphore` cannot distinguish which task called `release()`; calling `release()` when `borrowed > 0` by a non-holder shifts the permit balance and will cause the true holder's later `release()` to raise `ValueError` or permit over-admission (**caller UB**).

### 3.9 `CapacityLimiter`

1. **Affinity Tier & Call Context**: `acquire()` is **T2**; `try_acquire()`, `release()`, `total_tokens` (get/set), `total_capacity`, `available_capacity`, `borrowed_tokens`, `available_tokens`, and `snapshot()` are **T1**.
2. **Lifecycle & Ownership**: Anonymous dynamically resizable integer token limiter. Constructor and `total_tokens` setter require strictly **integer `int >= 1`** (rejects `bool`, `float`, `<= 0` with `TypeError` / `ValueError`).
3. **Core Concurrency Invariants**:
   - Single-mutex state `(total_tokens: usize, borrowed: usize, waiters, granted_tickets)`: `borrowed >= 0` always holds.
   - Dynamic shrink below `borrowed` does NOT interrupt active borrowers; subsequent `release()` calls decrement `borrowed` silently (absorbing deficit) until `borrowed < total_tokens` before waking new waiters.
   - Upscaling `total_tokens` wakes at most `total_tokens.saturating_sub(borrowed)` queued FIFO waiters outside the lock.
4. **Cancellation Contract**: Same `WaiterId` + `granted_tickets` conservation as `Semaphore`; cancelled in-flight grants roll back `borrowed` and wake the next waiter if `borrowed < total_tokens`.
5. **Ordering & Fairness**: Strict FIFO + anti-barging (`borrowed < total_tokens && waiters.is_empty()`).
6. **Reentrancy, Close & Fault Semantics**: `release()` when `borrowed == 0` raises `ValueError`. No `close()`.
7. **Observers & Snapshot Semantics**: `snapshot()` atomically returns `(total_tokens, available_tokens, borrowed_tokens)` under one mutex (`available_tokens = total_tokens - borrowed_tokens`, possibly negative during shrink deficit); `available_capacity = max(0, total_tokens - borrowed)`. Individual properties are single-read snapshots and NOT mutually atomic.
8. **Explicit Non-Guarantees (UB / Out of Scope)**:
   - **Anonymous borrow/release mismatch** (unpaired `release()` or missing `release()` — always prefer `async with limiter:`).
   - **Cross-property reads without `snapshot()`**: Reading `total_tokens`, `borrowed_tokens`, and `available_tokens` separately under concurrent mutation yields non-atomic views.

### 3.10 `Event`

1. **Affinity Tier & Call Context**: `set()` and `is_set()` are **T1**; `wait()` is **T2**.
2. **Lifecycle & Ownership**: Single-shot, monotonic, irreversible sticky broadcast (`False -> True`). Permanently provides **no `clear()`**.
3. **Core Concurrency Invariants**: Once `set()` transitions state to `True`, `is_set()` stays `True` forever, all previously registered waiters are drained and woken outside the lock, and every future `wait()` returns immediately without registering.
4. **Cancellation Contract**: Fast path checks `is_set` under mutex; if unset, `wait_or_register()` registers a `WaiterId`. Cancelling `wait()` removes only that `WaiterId` entry (safe even after `set()` fired).
5. **Ordering & Fairness**: Broadcast wakeup in registration order.
6. **Reentrancy, Close & Fault Semantics**: `set()` is idempotent and safe to call repeatedly from any thread; closed waiter loops are safely ignored during broadcast drain.
7. **Observers & Snapshot Semantics**: `is_set()` is an atomic read; `set()` is linearizable with `wait()`.
8. **Explicit Non-Guarantees (UB / Out of Scope)**:
   - **Multi-round reuse or resetting**: An `Event` cannot be reset. Use `Barrier`, `Condition`, or allocate a fresh `Event` per round.

### 3.11 `Condition`

1. **Affinity Tier & Call Context**: `notify()` and `notify_all()` are **T1** (thread-safe and lock-free with respect to the business `Lock`); `acquire()`, `release()`, `__aenter__()`, `__aexit__()`, `wait()`, and `wait_for()` are **T2** (bound to active `asyncio.Task` through the underlying `Lock`).
2. **Lifecycle & Ownership**: Reusable condition variable permanently paired with a `multiloop.Lock` (validated in `__init__` with `isinstance(lock, Lock)` -> `TypeError` otherwise; if omitted, creates a fresh `Lock`).
3. **Core Concurrency Invariants**:
   - `wait()` and `wait_for()` MUST hold `self._lock` on entry (checked upfront -> `RuntimeError` if not owned by current task).
   - `wait()` atomically registers its `WaiterId` in `RawAsyncCondition` **before** calling `self._lock.release()`, eliminating the lost-notification window between unlock and park.
   - Before `wait()` returns OR propagates an exception / `CancelledError`, it **always re-acquires `self._lock`** (via cancellation-absorbing retry loop under `CancelScope(shield=True)`).
4. **Cancellation Contract**:
   - If cancelled while parked, `cancel_or_forward(ticket_id)` forwards any already-popped notification in `notified_tickets` to the next queued waiter.
   - If woken and cancelled while re-acquiring `self._lock`, `wait()` completes `_reacquire_lock()`, calls `forward_notify()` so the notification is not lost, and then propagates cancellation.
5. **Ordering & Fairness**: `RawAsyncCondition` queues waiters FIFO; each `notify(n)` pops at most `min(n, current_waiter_count)` under a single mutex acquisition (preventing a fast re-entering waiter from consuming two notifications from one `notify(n)` call).
6. **Reentrancy, Close & Fault Semantics**:
   - `notify()` does **NOT** require holding `self._lock` at the exact instant of the `notify()` call (enabling the release-then-notify anti-convoy pattern).
   - `notify(n <= 0)` is a safe no-op.
7. **Observers & Snapshot Semantics**: Waiter count is internal/diagnostic only.
8. **Explicit Non-Guarantees (UB / Out of Scope)**:
   - **Modifying shared state / predicate WITHOUT holding the paired `self._lock` before calling `notify()`**: Doing so creates a classic lost-wakeup race between predicate update and `wait()`'s unlock-to-park transition and is **explicitly NOT protected (caller UB)**. Always mutate state under `async with cond:`.
   - **Spurious / stolen wakeups**: Because `notify()` releases `self._lock` or another waiter may consume the condition between wakeup and lock re-acquisition, callers MUST guard conditions with `while not pred:` or `await cond.wait_for(...)` (never `if not pred:`).
   - **Permanent lock deadlock during cancellation cleanup**: If another task permanently deadlocks on `self._lock`, a cancelled `wait()` cannot finish `_reacquire_lock()`.

```python
async def producer(cond: Condition, items: list[int], val: int) -> None:
    async with cond:
        items.append(val)
    cond.notify()


async def consumer(cond: Condition, items: list[int]) -> int:
    async with cond:
        while not items:
            await cond.wait()
        return items.pop(0)
```

### 3.12 `Barrier`, `BarrierWaitResult`

1. **Affinity Tier & Call Context**: `abort()` and `reset()` are **T1**; `wait()` is **T2**.
2. **Lifecycle & Ownership**: Cyclic $N$-party barrier (`parties >= 1`, `ValueError` if `<= 0`). Auto-resets `generation` upon round completion until broken or aborted.
3. **Core Concurrency Invariants**:
   - Monotonic `generation: u64` binds every waiter to the exact round it entered.
   - When the $N$-th party arrives on a healthy round, `generation` advances atomically, all $N-1$ waiting parties wake with unique indices `0 .. parties - 2`, and the $N$-th party receives `index = parties - 1` (`is_leader == (index == 0)`).
   - **Pre-trip cancellation auto-break**: If any waiting party is cancelled before the round completes, `cancel_waiter(generation, ticket_id)` atomically sets `broken = True`, advances `generation`, and wakes all other waiters of that round with `RuntimeError`.
4. **Cancellation Contract**:
   - **Pre-trip cancellation**: Breaks the barrier and wakes remaining round peers with `RuntimeError`.
   - **Post-trip cancellation**: If the $N$-th party already tripped the round (`generation` already advanced) before a woken waiter resumes and gets cancelled, `cancel_waiter` matches old `generation != current`, does NOT break the new round, and the cancelled waiter raises `CancelledError` while the remaining $N-1$ parties proceed normally.
5. **Ordering & Fairness**: Arrival `index` (`0 .. parties - 1`) follows lock acquisition order; `index == 0` has `BarrierWaitResult.is_leader == True`.
6. **Reentrancy, Close & Fault Semantics**: `abort()` breaks the barrier and wakes current waiters with `RuntimeError`; subsequent `wait()` calls raise `RuntimeError` immediately until `reset()` is called. `reset()` clears `broken` and wakes any current round waiters with `RuntimeError`.
7. **Observers & Snapshot Semantics**: `parties`, `broken`, `n_waiting` are point-in-time single-lock snapshots.
8. **Explicit Non-Guarantees (UB / Out of Scope)**:
   - **Fewer than `parties` arriving without cancellation/timeout** -> permanent wait (UB).
   - **Forgetting `reset()` after break/abort** -> all future `wait()` fail immediately until `reset()`.
   - **More than `parties` tasks arriving simultaneously**: Round membership and ordering among $> N$ racing tasks are non-deterministic.
   - **Leader loop closure mid-trip**: If the task assigned `index == 0` belongs to an event loop that closes before resuming, no surviving task in that round receives `is_leader == True`.

### 3.13 `AsyncWaitGroup`

1. **Affinity Tier & Call Context**: `add()` and `done()` are **T1**; `wait()`, `holding()`, and `track()` are **T2** (with `wg.track(coro)` calling `add(1)` eagerly at the call site).
2. **Lifecycle & Ownership**: Reusable across sequential rounds only after all `wait()` calls from the prior round have returned. Positive count increments must occur before waiting via `add(N)` or eager `wg.track(coro)`.
3. **Core Concurrency Invariants**:
   - Single-mutex `(counter: usize, waiters, next_waiter_id)`: `counter` never underflows `< 0` and never overflows `usize` (`RuntimeError` fail-fast).
   - Reaching `counter == 0` via `done()` or `add(-n)` atomically drains `waiters` and wakes all registered waiters outside the lock; `wait()` sees `counter == 0` under the lock and returns immediately.
   - **Go Happens-Before Law**: Every positive `add(+n)` that transitions `counter` from `0` to `> 0` **MUST happen-before** `wait()` is called (use `wg.add(N)` before spawning, or pass `wg.track(coro)` directly to `tg.start_soon(...)` / `pool.submit(...)`).
4. **Cancellation Contract**: Cancelled `wait()` removes its `WaiterId` ticket (`cancel_waiter_ticket`) without affecting the counter or other waiters. `track(coro)` and `async with wg.holding():` guarantee `done()` runs in `finally:` (or on `.close()`).
5. **Ordering & Fairness**: All registered waiters wake concurrently when `counter` hits `0`.
6. **Reentrancy, Close & Fault Semantics**: Underflow (`done()` on `0` or `add(-k)` exceeding `counter`), overflow, or `bool` passed as delta raises `RuntimeError` / `TypeError`. `track()` on non-coroutine/callable raises `TypeError`.
7. **Observers & Snapshot Semantics**: `AsyncWaitGroup` exposes no public mutable counter property for control flow.
8. **Explicit Non-Guarantees (UB / Out of Scope)**:
   - **Concurrent `add(+n)` from `0` racing with `wait()`**: `wait()` may observe `counter == 0` before `add(+n)` executes and return prematurely (**caller UB**).
   - **Concurrent reuse**: Calling `add(+n)` for round 2 before all `wait()` calls from round 1 have returned.
   - **Discarding `wg.track(coro)` without awaiting, submitting, or calling `.close()`**: Because `add(1)` runs eagerly and Python 3.14t `__del__` cannot safely call `done()`, discarding an unawaited tracked coroutine permanently leaks the counter (emitting a `RuntimeWarning`).
   - **`async with wg.holding():` used as a substitute for `add`-before-spawn**: `holding()` increments only when entered inside the child task and must only be used when an outer count already guards the spawn.

### 3.14 `AsyncOnce`

1. **Affinity Tier & Call Context**: `do(fn, *args, **kwargs)` is **T2**; diagnostic `_done` / completion inspection is **T1**.
2. **Lifecycle & Ownership**: Single-shot irreversible latch (`Init -> Executing -> DoneValue | DoneErr`). Once transitioned out of `Init`, the outcome is cached permanently for the lifetime of the `AsyncOnce` instance.
3. **Core Concurrency Invariants**:
   - Across arbitrary concurrent callers across OS threads and loops, **at most one leader** executes `fn(*args, **kwargs)`.
   - All followers block until leader completion, then receive the cached return value or raise a traceback-stripped clone of the cached exception (preserving `__cause__` / `__context__` without cross-thread `__traceback__` races).
   - **Guaranteed Exception Fallback**: Even if `_clone_exception()` encounters an un-clonable custom exception (`__slots__` / raising `__getattr__` / `BaseException`), `AsyncOnce` MUST store a fallback exception (never `DoneValue(None)`).
4. **Cancellation Contract**:
   - **Follower cancellation**: Cancelling a follower removes only its `WaiterId` entry; leader execution and other followers proceed unaffected.
   - **Leader cancellation**: The leader re-raises `asyncio.CancelledError`, while `AsyncOnce` transitions permanently to `DoneErr(RuntimeError("AsyncOnce execution was cancelled"))` and wakes all waiting followers (and rejects future callers) with that `RuntimeError`.
5. **Ordering & Fairness**: First caller to acquire the Rust `OnceInner` mutex in `Init` becomes leader; remaining callers wait in `waiters`.
6. **Reentrancy, Close & Fault Semantics**: Non-reentrant and permanently poisoned on failure/cancellation (no retry). Supports both sync and async `fn` (sync exceptions caught before `complete()`).
7. **Observers & Snapshot Semantics**: `_done` / `is_done()` is an atomic read under `OnceInner`.
8. **Explicit Non-Guarantees (UB / Out of Scope)**:
   - **Recursive `once.do()` inside `fn()`**: The leader waits on itself forever (**permanent self-deadlock = UB**).
   - **Retry expectations**: Failed or cancelled `fn` permanently poisons `AsyncOnce`; create a new `AsyncOnce` if retryable initialization is needed.
   - **Different functions/arguments per caller**: Only the winning leader's `(fn, args, kwargs)` executes; losers' callables and arguments are ignored.
   - **Shared mutable return values**: Mutating a returned mutable object concurrently across tasks requires external synchronization (`Lock`, `AsyncRWMutex`, etc.).

---

## 4. Audit Triage & Change Governance

### 4.1 Class A / Class B / Class C Triage Matrix

Every concurrency bug report, audit finding, or proposed feature MUST be triaged into one of three classes **before writing code**:

| Class | Definition | Required Action | Forbidden Action |
|---|---|---|---|
| **Class A (In-Contract Library Bug)** | Caller obeys ALL 6 Global Laws and ALL 8 component contract dimensions, yet data race, deadlock, lost wakeup, token leak, or invariant breach occurs. | **P0 fix required**: write a deterministic minimal reproduction test (`--count=50`), fix under [Section 5](#5-implementation-invariants--pre-change-checklist), and verify Rust + Python gates. | Skipping reproduction test; guessing fixes without identifying broken invariant. |
| **Class B (Out-of-Contract Caller UB)** | Scenario violates Law 1–6 or falls under Dimension 8 (`Explicit Non-Guarantees`). | **Do NOT add defensive fallback state machines**. Either reject at entry with an $O(1)$ fail-fast `RuntimeError`/`ValueError` check OR close citing `SEMANTICS.md` Section 3.X. | Adding weakref auto-reaping, dual-track hacks, or complex recovery paths that bloat valid state machines. |
| **Class C (Contract Gap / Ambiguity)** | Behavior is unspecified or contradictory across `SEMANTICS.md` and `API.md`. | **Update `SEMANTICS.md` (+ `SEMANTICS_ZH.md`) and get design approval first**, then implement code/docs consistently. | Changing behavior first and retrofitting docs afterwards. |

### 4.2 Mandatory Verification Gates

1. **Rust State-Machine Conservation Unit Tests (`src/tests.rs`)**: Every Rust primitive (`RawTaskCancelState`, `NativeWorkerPool`, `RawAsyncChannel`, `RawAsyncWaitGroup`, `RawAsyncRWMutex`, `RawAsyncLock`, `RawAsyncSemaphore`, `RawAsyncCapacityLimiter`, `RawAsyncEvent`, `RawAsyncCondition`, `RawAsyncBarrier`, `RawAsyncOnce`) MUST have direct unit tests in `src/tests.rs` verifying conservation equations under cancellation, closed-loop rollback, and boundary transitions.
2. **Targeted Concurrency Stress (`--count=50`)**: Any change to concurrency paths requires `--count=50` on the specific test file/function (never the entire suite simultaneously).
3. **Documentation Drift Gate (`tests/test_docs.py`)**: Enforces 100% symbol coverage of `multiloop.__all__` in both `API.md` and `SEMANTICS.md`, all 8 contract dimensions per component section, valid Python code block AST parsing, and EN/ZH structural parity.

---

## 5. Implementation Invariants & Pre-Change Checklist

### 5.1 Rust Core Concurrency Boundaries & Memory Ordering

| Component | State Guard & Boundary | Key Internal Invariant / Memory Ordering |
|---|---|---|
| `NativeWorkerPool` (`src/pool.rs`) | Flume global + local queues; per-worker `Mutex<VecDeque>`; `idle_mask: Box<[AtomicU64]>` | 4-tier `pop_work` + `PollerGuard` RAII (`num_polling`, `Relaxed`); Dekker Store-Load synchronization uses `SeqCst` on `idle_mask` plus `fence(Ordering::SeqCst)` in `claim_one_idle_worker()`; `is_closed` uses `Release`/`Acquire`; shutdown drains global, local, and worker buffers completely. |
| `RawAsyncChannel` (`src/channel.rs`) | `parking_lot::Mutex<ChannelState>`; any thread send/recv/close | Anti-barging FIFO with `WaiterId (u64)` tickets (`src/waiter.rs`), `in_flight_putters`/`in_flight_getters` reservations, out-of-lock `call_soon_threadsafe` wakeups, and automatic token forwarding on cancellation or closed target loop. |
| `RawAsync*` Sync (`src/sync.rs`, `src/waitgroup.rs`, `src/rwlock.rs`) | Single `parking_lot::Mutex` per primitive; any thread signal/register | Fast-path + locked waiter registration share one mutex; `WaiterId` tickets prevent ABA reuse; `Barrier` adds monotonic `generation`; `Condition` registers waiter before releasing `Lock` and uses `_reacquire_lock` + `forward_notify()` on cancel. |
| `RawTaskCancelState` (`src/cancel.rs`) | `parking_lot::Mutex<TaskCancelInner>` + `AtomicBool`/`AtomicU64` fast caches | Owner task pushes/pops scopes and parks `WaiterEntry` (`_multiloop_cancel_state` attribute, `WeakKeyDictionary` fallback for slots proxies); any thread may call `cancel_scope()` with wakeups dispatched outside the lock. |
| `AtomicMetrics` (`src/metrics.rs`) | `#[repr(align(64))] PaddedAtomic` counters | `Relaxed` atomic updates cache-line padded to avoid multi-core false sharing. |

### 5.2 Critical Race Traps & Pre-Change Checklist

**Recurring Race Patterns to Avoid**:
- **Lost wakeup (fast path vs lock)**: Always re-check readiness under the same `parking_lot::Mutex` that extracts wakeups; invoke `loop.call_soon_threadsafe(...)` only **after** dropping the mutex (`src/waiter.rs`).
- **Cancellation re-acquire & ticket ABA**: Async cleanup requiring lock re-acquisition (`Condition._reacquire_lock`, `TaskGroup` drain, `wait_cancellable`) must mask/absorb cancellation cleanly; waiter removal must verify `WaiterId` (plus `generation` for `Barrier`) and forward already-granted permits/items/notifications.
- **Observer check-then-act & multi-lock deadlock**: Never emit `call_soon_threadsafe`, call `coro.close()`, touch another component lock, or `await` while holding any lock (follow Law 6 order). Preserve 64-byte alignment on metrics and `SeqCst` barriers on lock-free wakeups.

**Mandatory Pre-Change Checklist**:
- [ ] Confirmed whether report is **Class A** (in-contract bug), **Class B** (caller UB -> reject fail-fast or reject via Section 3.X), or **Class C** (update `SEMANTICS*.md` first).
- [ ] Registration, fast-path re-check, and wakeup extraction share one mutex, with `call_soon_threadsafe` / `coro.close()` strictly outside locks.
- [ ] Cancellation / closed-loop paths verify `WaiterId` (+ `generation` on `Barrier`) and forward or roll back any in-flight grants/tokens.
- [ ] Rust state-machine unit test added in `src/tests.rs` + deterministic minimal Python repro test stress-tested via single-file `pytest ... --count=50`.
- [ ] Public signatures, `__init__.pyi`, and EN/ZH docs (`API*.md`, `SEMANTICS*.md`, `CHANGELOG.md`) updated in sync (`make lint` & `make test-docs` green).

---

## 6. Related Documents

- [API.md](API.md) — Complete API reference and primitive selection table
- [CHANGELOG.md](../CHANGELOG.md) — Release history (`v0.2.0` breaking semantic tightenings & Class A fixes)
- [AGENTS.md](../AGENTS.md) — AI development guide and repository navigation
