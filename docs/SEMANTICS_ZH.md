# multiloop 并发语义契约规范（Concurrency Semantics Contract）

**[English](SEMANTICS.md)**

> **面向调用方、代码评审与贡献者的规范性契约（`v0.2.0`）。**
>
> 本文档明确定义 `multiloop` 中每一个并发组件在语义正确使用时**100% 保证满足的并发安全与不变式**、**明文不受保护的未定义行为（UB）边界**，以及**核心内部实现不变量与修改前检查清单**。

---

## 目录

- [1. 全局并发宪法](#1-全局并发宪法)
- [2. 八维组件契约模板](#2-八维组件契约模板)
- [3. 组件语义契约明细](#3-组件语义契约明细)
  - [3.1 取消原语（`CancelScope`、`fail_after`、`fail_at`、`move_on_after`、`move_on_at`、`sleep`、`wait_cancellable`、`checkpoint`、`current_effective_deadline`）](#31-cancelscope-fail_after-fail_at-move_on_after-move_on_at-sleep-wait_cancellable-checkpoint-current_effective_deadline)
  - [3.2 多事件循环线程池（`EventLoopThreadPool`、`PoolOptions`、`create_pool`、`run_in_pool`）](#32-eventloopthreadpool-pooloptions-create_pool-run_in_pool)
  - [3.3 结构化并发（`TaskGroup`、`TaskHandle`、`TaskState`、`TaskStatus`）](#33-taskgroup-taskhandle-taskstate-taskstatus)
  - [3.4 级联取消树（`AsyncContext`）](#34-asynccontext)
  - [3.5 通道与多路复用（`Channel`、`SendChannel`、`ReceiveChannel`、`select_channel`）](#35-channel-sendchannel-receivechannel-select_channel)
  - [3.6 互斥锁（`Lock`）](#36-lock)
  - [3.7 读写锁（`AsyncRWMutex`）](#37-asyncrwmutex)
  - [3.8 有界信号量（`Semaphore`）](#38-semaphore)
  - [3.9 动态容量限流器（`CapacityLimiter`）](#39-capacitylimiter)
  - [3.10 一次性粘性广播事件（`Event`）](#310-event)
  - [3.11 条件变量（`Condition`）](#311-condition)
  - [3.12 循环栅栏（`Barrier`、`BarrierWaitResult`）](#312-barrier-barrierwaitresult)
  - [3.13 等待组（`AsyncWaitGroup`）](#313-asyncwaitgroup)
  - [3.14 单次执行闩锁（`AsyncOnce`）](#314-asynconce)
- [4. 审计分诊与变更治理协议](#4-审计分诊与变更治理协议)
- [5. 内部实现不变量与修改前检查清单](#5-内部实现不变量与修改前检查清单)
- [6. 相关文档](#6-相关文档)

---

## 1. 全局并发宪法

`multiloop` 全部并发原语运行在 **Python 3.14t（自由线程 / 无 GIL）真实多核物理并行**之下，横跨多个 OS 线程与相互隔离的 `asyncio` 事件循环。所有组件无条件遵守以下六条全局宪法；调用方越界即进入未定义行为（UB）。

### 1.1 宪法 1 — 四级线程/循环亲和性分类法（`T1` / `T2` / `T3` / `T4`）

每个公开 API 必须明确归入以下四级亲和性之一。越界调用要么在 $O(1)$ 入口 fail-fast 抛 `RuntimeError`，要么明文记为 UB：

| 等级 | 名称 | 允许的调用方与执行上下文 | 禁止用法（Fail-Fast 或 UB） |
|---|---|---|---|
| **T1** | 全线程 Sync + Async 安全 | 任意 OS 线程同步调用及任意事件循环异步调用均安全（`Channel`、`Event.set`、`AsyncWaitGroup.add/done`、`CancelScope.cancel`、`AsyncContext.cancel`、`Barrier.abort/reset`、`Condition.notify`、`TaskStatus.started`、`TaskGroup.cancel_all`）。 | 同步阻塞方法（`Channel.send_sync`、`Channel.recv_sync`）**严禁**在运行中的事件循环线程调用（立即抛 `RuntimeError`）。 |
| **T2** | 跨事件循环 Async 安全 | 可从不同 OS 线程的独立事件循环并发 `await`（`Lock`、`Semaphore`、`CapacityLimiter`、`Event.wait`、`Condition`、`Barrier.wait`、`AsyncWaitGroup.wait`、`AsyncOnce`、`AsyncRWMutex`、`select_channel`、`EventLoopThreadPool` 控制与提交）。 | 异步方法必须在活跃 `asyncio.Task` / 运行中事件循环内调用，否则抛 `RuntimeError`；非异步方法遵循对应 T1/T2 规则。 |
| **T3** | 单事件循环物理绑定 | 物理绑定到唯一所属的 `asyncio.AbstractEventLoop`（`TaskGroup`、`TaskHandle`、`EventLoopThreadPool.submit` / `AsyncContext.submit` 返回的 `Future`）。 | 从任何其他事件循环或 OS 线程调用或等待一律 fail-fast 抛 `RuntimeError`。 |
| **T4** | 单任务栈 LIFO 绑定 | 绑定唯一活跃 `asyncio.Task` 且必须严格 LIFO 进出（`CancelScope`、`fail_after`/`move_on_after`/`fail_at`/`move_on_at`、`AsyncRWMutex` 读写守卫）。 | 禁止跨任务共享、禁止重复进入已使用/活跃实例、禁止非 LIFO 退出、禁止在单任务内手工 `.send()` 交叉驱动。 |

### 1.2 宪法 2 — 双轨取消清晰划界（Route 3 纯 Rust 栈 vs CPython `task.cancel()`）

`multiloop` 维护纯 Rust 任务取消栈（`RawTaskCancelState`），彻底避免与 CPython `task.cancelling()` 账本漂移：

1. `CancelScope` 仅驱动 **`multiloop` 取消感知等待点**（`sleep`、`checkpoint`、`wait_cancellable`、`Channel`、`select_channel`、`Lock`、`Semaphore`、`CapacityLimiter`、`Event`、`Condition`、`Barrier`、`AsyncWaitGroup`、`AsyncOnce`、`AsyncRWMutex`、`TaskGroup`、`TaskHandle`、`run_in_pool`），**永不修改 `task.cancelling()`**。
2. 裸 `asyncio.*` 阻塞原语（`asyncio.sleep`、`asyncio.Queue`、`asyncio.Event`、`asyncio.Lock`、`asyncio.wait_for`、`asyncio.gather` 及未桥接的裸 `await pool.submit(...)`）不订阅 `RawTaskCancelState`，**明文不受 `CancelScope` 保护**。请使用 `multiloop.sleep(...)` 或 `wait_cancellable(...)`。
3. `CancelScope(shield=True)` **仅屏蔽外层 `CancelScope` 取消与 deadline**，**绝不**屏蔽外部 CPython `task.cancel()`。
4. 每次进入作用域均记录基线 `enter_cancelling = task.cancelling()`，统一以 `task.cancelling() > enter_cancelling` 判定新到达的外部取消。外部 CPython `task.cancel()` 永远穿透 `MOVE_ON` 与 `FAIL_AFTER`。

### 1.3 宪法 3 — 所有权与零静默自动收尸法则

1. **任务绑定型原语**（`Lock`、`AsyncRWMutex`、`CancelScope`）绑定单调递增的 64 位 `task_token`。错任务释放或非法重入立即 fail-fast 抛 `RuntimeError`。
2. **零静默死持有者回收**：如果调用方未用 `async with` 而手动获取 `Lock` 或 `AsyncRWMutex` 后退出、崩溃或忘记释放，锁将永久保持持有状态（**永久死锁 = 调用方 UB**）。库绝不在已撕裂的临界区背后静默解锁。
3. **匿名令牌型原语**（`Semaphore`、`CapacityLimiter`、`AsyncWaitGroup`）不绑定任务所有权，在单一互斥锁内严格维护数学守恒律；未配对的 `acquire`/`release` 或 `add`/`done` 属调用方 UB。

### 1.4 宪法 4 — 参数与超时统一前置校验

1. 所有接受 `timeout`、`delay` 或 `deadline` 的 API **必须在任何非阻塞快路径之前**统一校验参数：
   - `NaN` 与 `-inf` 一律抛 `ValueError`。
   - `+inf` 与 `None` 表示无超时等待。
   - 阻塞操作传入有限值 `<= 0` 时，最多尝试一次非阻塞操作，未立即成功则抛 `multiloop.TimeoutError`（`sleep(delay <= 0)` 执行一次 `await checkpoint()`）。
2. 负容量、负令牌额度或负参与方数量一律抛 `ValueError`（严禁静默夹紧为 `0`）。

### 1.5 宪法 5 — 只读观测属性零副作用与弱一致快照

1. 所有诊断属性（`locked`、`owner`、`value`、`max_value`、`total_capacity`、`available_capacity`、`total_tokens`、`available_tokens`、`borrowed_tokens`、`qsize`、`empty`、`full`、`is_closed`、`is_set`、`broken`、`n_waiting`、`is_cancelled`、`is_done`、`status`、`get_metrics`）**严禁修改状态或唤醒等待者**。
2. 时点观测属性仅返回弱一致性快照用于监控和日志；基于观测属性编写 check-then-act 控制流（如 `if not lock.locked:`）属调用方 TOCTOU 竞态（**UB**），请使用原子 `try_*` 方法或 `CapacityLimiter.snapshot()`。

### 1.6 宪法 6 — 严格单向锁序与锁外回调

1. 每个原生原语的跨线程共享可变状态全部收敛在**单一** Rust `parking_lot::Mutex` 下（严禁 Python + Rust 双锁割裂）。
2. 持有任何 Python 或 Rust 锁期间，严禁调用 `loop.call_soon_threadsafe(...)`、用户回调、`coro.close()` 或获取另一把组件锁。
3. 取消与生命周期级联跨越分层 Python/Rust 组件时，必须严格遵守单向锁序，永远先释放外层锁再进入下一层：

```text
AsyncContext._lock -> (release) -> TaskGroup._children_lock -> (release) -> CancelScope._lock -> (release) -> RawTaskCancelState.state
```

---

## 2. 八维组件契约模板

[第 3 节](#3-组件语义契约明细) 中每个组件均按以下八个维度完整定义契约；后续任何 Issue 或 PR 动工前须先核对第 8 维。

1. **亲和等级与调用上下文**：明确 `T1`/`T2`/`T3`/`T4` 分级及合法线程/事件循环/任务上下文要求。
2. **生命周期与所有权**：单次或可复用、任务绑定或匿名、视图或拥有者以及 RAII 要求。
3. **核心并发不变式**：在合约使用下无条件成立的形式化数学与状态机不变式。
4. **取消契约**：在 `CancelScope` 与外部 `task.cancel()` 下的行为，以及令牌/预留守恒规则。
5. **顺序与公平性**：确切的排队策略（严格 FIFO、防插队、写优先、轮转）或明文不做公平性承诺。
6. **重入、关闭与故障语义**：fail-fast 异常类型、自死锁 UB、排空规则与永久毒化机制。
7. **观测属性与快照语义**：弱一致单点读取 vs 原子多字段快照。
8. **明确不受保护范围（UB / Out of Scope）**：`multiloop` 明确不提供安全保证的越界误用场景。

---

## 3. 组件语义契约明细

### 3.1 `CancelScope`, `fail_after`, `fail_at`, `move_on_after`, `move_on_at`, `sleep`, `wait_cancellable`, `checkpoint`, `current_effective_deadline`

1. **亲和等级与调用上下文**：`CancelScope` 上下文进入/退出、`sleep`、`wait_cancellable`、`checkpoint` 与 `current_effective_deadline` 均为 **T4**（绑定单一活跃 `asyncio.Task`）。`scope.cancel()`、`scope.deadline`（读写）、`scope.shield`（读写）、`scope.cancel_called` 与 `scope.cancelled_caught` 为 **T1**（全线程安全）。`fail_after`、`fail_at`、`move_on_after`、`move_on_at` 须在运行中事件循环内调用以读取 `loop.time()`。
2. **生命周期与所有权**：单次使用、任务绑定、严格 LIFO 入出栈（`RawTaskCancelState`）。重复进入已激活或已退出的 `CancelScope`、非 LIFO 乱序退出或跨任务退出一律抛 `RuntimeError`。超时辅助函数仅接受有限浮点数或 `+inf`（`NaN` / `-inf` 抛 `ValueError`）。
3. **核心并发不变式**：
   - 电平触发取消：一旦调用 `scope.cancel()` 或 `deadline` 到期，`scope` 永久处于已取消状态，只要处于栈中且未被屏蔽，就会中断所有后续 `multiloop` 等待点。
   - `shield=True` 屏蔽所有外层 `CancelScope` 的取消与 deadline（`current_effective_deadline()` 截断至最内层活跃屏蔽层）。
   - 纯 Rust 取消栈永不修改 CPython `task.cancelling()`。
4. **取消契约**：
   - `__aexit__` 永不推翻正常完成退出（`exc_type is None`）的代码块结果（即使并发触发 `scope.cancel()`，已完成操作结果依然生效且 `cancelled_caught` 保持 `False`）；仅当代码块以 `asyncio.CancelledError` 退出时，`PLAIN` 原样传播，`MOVE_ON` **仅**吸收自身取消（置 `cancelled_caught = True`），`FAIL_AFTER` **仅**将自身取消转换为 `multiloop.TimeoutError`（外层作用域或外部 `task.cancel()` 抛出的 `CancelledError` 一律原样穿透）。
   - 每个 `multiloop` 挂起等待点（`_await_cancellable`）在唤醒返回前都会再次校验 `is_effectively_cancelled()`，确保同 tick 唤醒与超时/取消竞态会先抛 `CancelledError` 并触发预约回滚或转发，而不会先提交副作用再在退出时报错。
   - 修改 `scope.shield` 时必须先释放 `CancelScope._lock` 再调用 Rust 层唤醒，确保 `call_soon_threadsafe` 在所有锁之外执行。
5. **顺序与公平性**：取消栈按由内而外顺序求值，遇到 `shield=True` 即停止。任意时刻单个任务在挂起点最多持有一个活跃 `parked: Option<WaiterEntry>` 槽位。
6. **重入、关闭与故障语义**：重入已使用 `CancelScope`、非 LIFO 弹出或跨任务 `__aexit__` 均抛 `RuntimeError`。`sleep(delay)` 对 `NaN` / `-inf` 抛 `ValueError`，对 `delay <= 0` 执行 `await checkpoint()`。`wait_cancellable(awaitable)` 通过 `asyncio.ensure_future` 包装外部可等待对象，在取消清理期使用取消吸收重试循环等待 `child` 彻底结束以防二次外部取消遗弃子任务，并原样保留外层取消/异常。
7. **观测属性与快照语义**：`cancel_called`、`cancelled_caught`、`deadline`、`shield` 与 `current_effective_deadline()` 反映瞬时状态；截止时间基于单调时钟 `loop.time()` 比较。
8. **明确不受保护范围（UB / Out of Scope）**：
   - **裸 `asyncio.*` 阻塞调用**：`asyncio.sleep`、`asyncio.Queue`、`asyncio.Event`、`asyncio.Lock`、`asyncio.gather`、`asyncio.wait_for` 或未桥接的裸 `await pool.submit(...)` 完全不响应 `CancelScope`。
   - **指望 `shield=True` 挡住外部 `task.cancel()`**：`CancelScope(shield=True)` 仅屏蔽外层 `CancelScope`，不屏蔽 CPython `task.cancel()`。
   - **单任务手工 `.send()` 交叉驱动多个 `_await_cancellable`**：同一 `asyncio.Task` 内并发推进多路取消等待会覆盖唯一的 `parked` 槽位（UB）。
   - **用 `wait_cancellable()` 包裹内部依赖 `shield=True` 的 `multiloop` 协程**：`wait_cancellable` 通过 `ensure_future` 创建新子任务并发送 CPython `child.cancel()`，会剥离父任务的 `RawTaskCancelState` 栈。
   - **跨时钟源传递绝对 `deadline`**：`loop.time()` 属于各事件循环局部时钟，跨线程事件循环间传递绝对截止时间需先确保共享同一单调基准（`time.monotonic()`）。

### 3.2 `EventLoopThreadPool`, `PoolOptions`, `create_pool`, `run_in_pool`

1. **亲和等级与调用上下文**：`start()`、`close()`、`abort()` 与 `wait_closed()` 为 **T2** 异步生命周期方法，可从任意**外部**运行中事件循环并发调用（`close()` 与 `abort()` 禁止从线程池自身 worker 内调用）；`submit()` 与 `submit_many()` 为 **T2** 同步方法，需在外部运行中事件循环内调用；`get_metrics()`、`is_running` 与 `num_threads` 为 **T1** 同步只读观测。`submit()` / `submit_many()` 返回的 `asyncio.Future` 为 **T3**（物理绑定于提交者的 `AbstractEventLoop`）。
2. **生命周期与所有权**：严格单向状态机 `CREATED -> STARTING -> RUNNING -> CLOSING -> CLOSED`。线程池为一次性生命周期（进入 `CLOSING`/`CLOSED` 后调用 `start()` 抛 `ThreadPoolClosedError`）。`run_in_pool()` 创建一次性池并在退出时在屏蔽下 `await pool.close()`，若启动前被取消则关闭未提交协程。
3. **核心并发不变式**：
   - 未指定 `pin_to` 的任务进入全局 `flume` 队列并参与工作窃取；指定 `pin_to=worker_idx` 保证 100% 确定性路由至该 worker 专属本地队列（越界 `[0, num_threads)` 抛 `ValueError`）。
   - `submit()` 在提交时刻捕获 `contextvars.copy_context()`，在目标 worker 循环中执行同步调用或异步协程。
   - `close(timeout=...)` 立即停止接新任务，在 `timeout` 内排空已接受任务（`None` 默认为 `5.0` 秒，`float("inf")` 表示无限等待），超时后执行两阶段强停并用 `ThreadPoolClosedError` 结束未执行项。
   - `start()` 若被取消，必须回收清理已启动的 worker 线程并迁移至 `CLOSED`；启动失败时须将异常状态传递/唤醒所有并发 `start()` 等待者，绝不将失败状态静默放行。
4. **取消契约**：
   - 向 `submit(..., cancel_scope=scope)` 传入全新的未使用 `CancelScope`，可将该作用域排他绑定至远端 worker 协程。`submit_many(..., cancel_scope=scope)` 仅允许 `len(targets) <= 1`（否则抛 `ValueError`）。
   - **取消 `submit()` 返回的调用侧 `asyncio.Future` 不会取消远端 worker 任务**；远端取消须通过 `CancelScope`、`TaskGroup(pool=pool)` 或 `AsyncContext`。
5. **顺序与公平性**：工作窃取调度器（私有缓存 -> 软闸门全局批量拉取 -> 本地专属队列 -> 单项回退与兄弟缓存窃取）。同一 `pin_to` 本地队列保持 FIFO，全局无跨 worker 顺序承诺。
6. **重入、关闭与故障语义**：
   - 在线程池自身 worker 线程内调用 `close()` 或 `abort()` 一律 fail-fast 抛 `RuntimeError`（杜绝自死锁）。
   - 并发 `close()` 在 `CLOSING` 态串行等待同一终结事件；`abort()` 不等待排空直接强停。
   - 在 `CLOSING`/`CLOSED` 后或 `start()` 完成前调用 `submit()` 抛 `ThreadPoolClosedError`。向 `submit()` 传入已进入或已使用过的 `CancelScope` 抛 `RuntimeError`。
   - `close(timeout=...)` 对 `NaN` / `-inf` 抛 `ValueError`，`<= 0` 直接触发超时强停。
7. **观测属性与快照语义**：`is_running` 仅在 `RUNNING` 态为 `True`（`STARTING` 与 `CLOSING` 期均为 `False`）。`num_threads` 与 `get_metrics()` 为时点快照。
8. **明确不受保护范围（UB / Out of Scope）**：
   - **直接取消返回的 `Future` 并期待远端任务停止**（除非通过 `TaskGroup(pool=pool)` 或 `CancelScope` 编排）。
   - **worker 内执行阻塞 OS 系统调用或无让出点的死循环**：协作式 `CancelScope` 与 `close(timeout)` 优雅排空无法中断 C 层阻塞或紧循环；强停超时后守护线程可能遗留。
   - **跨线程共享调用侧事件循环绑定的 `asyncio.*` 对象**（如 `asyncio.Lock`/`Queue`/`Event`）。
   - **多次 `submit()` 复用同一 `CancelScope`**，或在 `await pool.start()` 完成前并发抢调 `submit()`。

### 3.3 `TaskGroup`, `TaskHandle`, `TaskState`, `TaskStatus`

1. **亲和等级与调用上下文**：
   - `TaskGroup` 与 `TaskHandle` 均为 **T3**（物理绑定于进入 `async with tg:` 的唯一宿主 `AbstractEventLoop`）。从任何其他事件循环或线程调用 `start_soon()`、`start()` 或操作/等待 `TaskHandle`（`await handle`、`handle.status`、`handle.result`、`handle.exception`）一律 fail-fast 抛 `RuntimeError`。
   - `TaskGroup.cancel_all()` 与 `TaskStatus.started()` 为 **T1**（可跨 worker 线程安全调用）。
2. **生命周期与所有权**：
   - **严格单次使用、仅活跃期派生**：状态机单向迁移 `IDLE -> ACTIVE -> DRAINING -> EXITED_CLEAN | FAILED`。在 `IDLE`（进入 `async with` 之前）、`EXITED_CLEAN` 或 `FAILED` 态调用 `start_soon()`/`start()` 一律抛 `RuntimeError`；禁止重入已退出或已失败的 `TaskGroup`。
   - 通过 `ctx.task_group()` 创建时，活跃期 `TaskGroup` 持有创建它的 `AsyncContext` 强引用直至 `__aexit__` 结束，防止中间节点被 GC 回收。
3. **核心并发不变式**：
   - **结构化并发硬不变式**：离开 `async with TaskGroup()` 代码块时（无论正常结束、子任务报错、宿主异常或宿主被取消），**全部本地与 pool 子任务必定已物理终结**。
   - 在 `TaskGroup(pool=pool)` 模式下，退出排空栅栏必须等待 worker 侧协程真实结束信号，绝不能轻信调用侧可被外部提前取消的 `Future.done()`。
   - 指定 `max_concurrency` 或 `limiter` 时，并发执行数受 `CapacityLimiter` 节流，但不削弱退出排空与异常聚合契约。
4. **取消契约**：
   - 每个子任务拥有独立 `CancelScope`。首个非 `CancelledError` 子异常、宿主代码块异常、`cancel_all()` 或 `AsyncContext.cancel()` 均立即取消全部兄弟 `CancelScope` 与宿主 `CancelScope`。
   - 子任务因任何原因抛出 `asyncio.CancelledError`（自身 `CancelScope`、外部取消或显式 `raise CancelledError`），均仅静默取消该子任务本身，绝不级联取消兄弟任务或使任务组失败。
   - 宿主外部 CPython 取消统一通过 `task.cancelling() > enter_cancelling` 判定，并在屏蔽保护下排空全部子任务后重抛 `CancelledError`。
5. **顺序与公平性**：子任务无序并发完成；多异常聚合进 `BaseExceptionGroup` 时按收集顺序排列（宿主异常与各失败子异常）。
6. **重入、关闭与故障语义**：
   - `TaskStatus.started()` 最多调用一次，重复调用抛 `RuntimeError`。
   - 若 `await tg.start(...)` 在等待 `task_status.started()` 期间被取消，立即取消未就绪子任务，且 `finally:` 绝不掩盖调用者的 `CancelledError`。
   - 单个非取消异常直接原样抛出；多个异常聚合为 `BaseExceptionGroup`。
7. **观测属性与快照语义**：`TaskHandle.status`（`PENDING` / `STARTED` / `FINISHED`）、`result` 与 `exception` 均为 T3 宿主循环时点读取（未完成读 `result`/`exception` 抛 `RuntimeError`，已取消抛 `CancelledError`）。
8. **明确不受保护范围（UB / Out of Scope）**：
   - **跨事件循环等待 `TaskHandle` 或派生子任务**：pool 子任务反向调用宿主 `tg.start_soon()` 或在 worker 内 `await` 兄弟 `TaskHandle` 均明文禁止（fail-fast `RuntimeError`；跨循环传值请用 `Channel`、`Event` 或 `AsyncOnce`）。
   - **直接操纵或取消私有属性 `handle._task`**：属内部私有实现，越界调用为 UB。
   - **子任务阻塞于裸 `asyncio.*` 原语**：退出排空只能被动等待不响应 `CancelScope` 的子任务自然结束。

### 3.4 `AsyncContext`

1. **亲和等级与调用上下文**：`AsyncContext(parent=...)` 构造、`parent`、`is_cancelled`、`cancel()` 与 `task_group()` 为 **T1**（全 OS 线程安全）。`submit()` 为 **T2**（需在调用侧运行中的事件循环内调用以创建返回的 `asyncio.Future`，该 `Future` 在调用侧循环上为 **T3**）。
2. **生命周期与所有权**：单向不可逆取消广播树（`active -> cancelled`）。`async with ctx:` 在 `__aexit__` 自动触发 `ctx.cancel()`。由 `ctx.task_group()` 创建的活跃 `TaskGroup` 在退出前强引用 `ctx`；已取消节点自动从父节点摘除以防引用环泄漏。
3. **核心并发不变式**：
   - `cancel()` 具备原子性与幂等性：在 `self._lock` 下提取子节点、关联 `TaskGroup` 与在途 `CancelScope` 快照并**立即释放 `self._lock`**，再在锁外执行级联取消（遵守宪法 6 锁序）。
   - `task_group()` 创建 `TaskGroup` 后在 `self._lock` 内完成检查与登记，若已取消则在**释放 `self._lock` 之后**调用 `_cancel_from_context()`。
   - `submit()` 必须在调用 `pool.submit()` 前释放 `self._lock`，并在锁外安全关闭未提交或传参错误时的协程对象。
4. **取消契约**：分别通过 worker `CancelScope`（`submit()`）与 `TaskGroup._cancel_from_context()`（`task_group()`）广播取消。对已取消的 `AsyncContext` 调用 `submit()` 会关闭协程并返回已取消的 `Future`；调用 `task_group()` 会返回预取消的 `TaskGroup`。
5. **顺序与公平性**：兄弟上下文、子组与工作任务间的取消广播顺序不做约定。
6. **重入、关闭与故障语义**：`ctx.submit(pool, target, ...)` 禁止调用方传入 `cancel_scope=` 关键字参数，否则先关闭协程对象并抛 `TypeError`。重复调用 `cancel()` 幂等无副作用。
7. **观测属性与快照语义**：`is_cancelled` 与 `parent` 为时点快照。
8. **明确不受保护范围（UB / Out of Scope）**：
   - **非结构化并发**：`ctx.cancel()` 与退出 `async with ctx:` 仅发送广播信号，**不等待**已提交任务结束；需要退出排空请使用 `ctx.task_group(pool=pool)`。
   - **任务忽略 Route 3 等待点**：阻塞在裸 `asyncio.*` 调用中的任务不会响应 `ctx.cancel()`。
   - **丢失 `AsyncContext(parent=...)` + 裸 `submit()` 链中间节点的强引用**：若中间 `AsyncContext` 节点没有任何活跃 `TaskGroup` 或调用方引用保活，在触发取消前可能被 GC 回收（请保留活跃上下文链引用）。

### 3.5 `Channel`, `SendChannel`, `ReceiveChannel`, `select_channel`

1. **亲和等级与调用上下文**：
   - `Channel`、`SendChannel` 与 `ReceiveChannel` 的非阻塞方法（`try_send`、`try_recv`、`close`、观测属性）与同步方法（`send_sync`、`recv_sync`）为 **T1**，但**严禁在运行中的事件循环线程内调用 `send_sync` / `recv_sync`**（立即抛 `RuntimeError`）。
   - `send`、`recv`、`__anext__` 与 `select_channel` 为 **T2**（活跃 `asyncio.Task` 内跨循环安全）。
2. **生命周期与所有权**：
   - `Channel(maxsize=0)`：`maxsize < 0` 抛 `ValueError`；`maxsize == 0` 表示**无界通道**（显式区别于 Go 无缓冲 rendezvous channel）；`maxsize > 0` 为有界通道。
   - `ch.split()` 返回一对 `(SendChannel, ReceiveChannel)` 轻视图，**并非**引用计数句柄。
   - **`ReceiveChannel` 移除 `close()`、`__aenter__()` 与 `__aexit__()`**：它严格是只读方向视图，仅 `Channel` 与 `SendChannel` 拥有关闭通道能力。
3. **核心并发不变式**：
   - **严格消息守恒**：每条成功发送的消息在通道排空报错前必被恰好一个接收者消费（零丢失、零重复）。
   - **有界容量守恒**：当 `maxsize > 0` 时，在 `ChannelState` 互斥锁下始终满足 `buffer.len() + in_flight_getters.len() + in_flight_putters.len() <= maxsize`。
   - **防插队 FIFO（Anti-Barging）**：当 `putters` 队列非空时，`try_send` 与新到的 `send` 快路径拒绝插队；当 `getters` 队列非空时，`try_recv` 与 `recv` 快路径不超越队头等待者。
   - **`select_channel` 零丢失**：通过单一仲裁 `Future`（`arbiter_fut`）与取消时的 `forward_select_wakeup()` 保证消息不丢；返回 `(winning_channel, item)` 或非阻塞轮询 `default`；忽略单个已关闭且排空的通道，直至全部候选通道均关闭且排空时抛 `ChannelClosedError`。
4. **取消契约**：
   - `timeout` 在任何快路径前完成校验（`NaN` / `-inf` 抛 `ValueError`）。
   - 阻塞中的 `send` / `recv` / `select_channel` 被取消时，按 `WaiterId` 精准注销；若在途预留或消息已完成交接（`in_flight_putters` / `in_flight_getters` / `select`），自动在锁外回滚并向后转发。目标事件循环已关闭时执行同等回滚转发。
5. **顺序与公平性**：
   - `putters` 与 `getters` 均严格遵守 FIFO。
   - `select_channel` 中直连 `recv()` 的 `getters` 严格优先于 `select_watchers`；第 1 阶段采用线程本地轮转索引探测，因此**参数位置不提供优先级**。
6. **重入、关闭与故障语义**：
   - `close()` 幂等：立即标记关闭并唤醒全部等待 `putters` 报 `ChannelClosedError`，已入缓冲与在途消息允许完整读取排空，排空后再唤醒所有 `getters` / `select_watchers` 报 `ChannelClosedError`。
   - 向已关闭通道发送抛 `ChannelClosedError`；空开通道 `try_recv` 抛 `WouldBlock`，关闭且排空抛 `ChannelClosedError`。
   - `select_channel()` 零通道、同时传 `timeout` 与 `default`、或传入重复通道对象均抛 `ValueError`。
7. **观测属性与快照语义**：`is_closed`、`qsize()`、`empty()`、`full()`、`maxsize` 均为弱一致快照。在途预留交接窗口内，有界通道可能同时测得 `empty() == True` 与 `full() == True`。
8. **明确不受保护范围（UB / Out of Scope）**：
   - **在运行中的事件循环线程调用 `send_sync` / `recv_sync`**（阻塞线程或自死锁，fail-fast 抛 `RuntimeError`）。
   - **指望 `send_sync(..., timeout=None)` / `recv_sync(..., timeout=None)` 响应 `SIGINT` / `Ctrl-C`**：Rust `Condvar::wait` 无限阻塞不轮询 Python 信号。
   - **误以为多生产者各自持有引用计数 `SendChannel`**：关闭任意一个 `SendChannel` 会立即关闭底层共享通道（多生产者关断协调请用 `AsyncWaitGroup` 或 `TaskGroup`）。
   - **依赖 `select_channel` 参数先后顺序或相同调用节拍消除轮转混叠**：高优先级通道应先用 `try_recv()` 显式抽干后再调用 `select_channel()`。

### 3.6 `Lock`

1. **亲和等级与调用上下文**：**T2**（跨事件循环异步安全）。`acquire()`、`try_acquire()` 与 `release()` 必须在活跃 `asyncio.Task` 内调用，否则抛 `RuntimeError`。
2. **生命周期与所有权**：可复用、**不可重入**、严格**任务绑定**的互斥锁（以 64 位 `task_token` 标识所有权）。仅加锁的任务本人允许调用 `release()`。
3. **核心并发不变式**：
   - 任意时刻至多一个任务持有锁（`LockState::Locked` vs `LockState::Unlocked`）。
   - 严格 FIFO 交接与防插队：只要存在排队 `waiters`，`try_acquire()` 与新到的 `acquire()` 快路径一律排队或返回 `False`，不允许后来者插队。
4. **取消契约**：排队 `acquire()` 任务以 `WaiterId` 挂起。若尚未获授直接取消则移除队列；若 `release()` 已在途授予所有权（`ticket_id`）但等待方尚未恢复即被取消，`cancel_waiter()` 原子将所有权 FIFO 转发给下一个存活等待者或恢复空闲。目标 loop 关闭触发同等转发。
5. **顺序与公平性**：跨所有事件循环与 OS 线程严格 FIFO。
6. **重入、关闭与故障语义**：
   - 同任务重入（在已持锁情况下再次 `acquire()` 或 `try_acquire()`）立即抛 `RuntimeError`。
   - 非持有任务或未加锁状态调用 `release()` 立即抛 `RuntimeError`。
   - **零死持有者自动收尸**：彻底移除弱引用与 `done_callback` 自动解锁机制。请始终使用 `async with lock:`。
7. **观测属性与快照语义**：`locked` 与 `owner` 为纯只读、**零副作用**的时点观测属性（`owner` 返回弱引用升级后的持有者 `Task` 或 `None`）。
8. **明确不受保护范围（UB / Out of Scope）**：
   - **忘记调用 `release()` 或异常未退出持锁块**：锁永久不释放，造成所有后续等待者永久死锁（**调用方 UB**）。
   - **AB-BA 多锁循环等待**或**父任务持锁等待子任务去拿同一把锁**（永久死锁 = UB）。

### 3.7 `AsyncRWMutex`

1. **亲和等级与调用上下文**：`AsyncRWMutex`（`reader()`、`writer()`）为 **T2**（活跃 `asyncio.Task` 内跨事件循环安全）。返回的 `_ReadLockGuard` 与 `_WriteLockGuard` 上下文守卫为 **T4**（单任务单次 `async with` 专用）。
2. **生命周期与所有权**：可复用锁配对单次守卫对象，内部记录 `(reader_depths, writer_token)`。守卫 `__aexit__` 严格校验当前任务 `task_token` 与获取时一致且拒绝重复退出（`RuntimeError`）。
3. **核心并发不变式**：
   - 状态严格满足互斥二选一：要么 `0` 个写者且 `>= 0` 个并发读者（按任务记录重入深度 `reader_depths`），要么 `1` 个独占写者且 `0` 个其他任务。
   - **写优先（Writer-Preference）**：只要 `write_waiters` 非空，新的非重入读者申请必须阻塞在排队写者之后，防止写者在高并发读流量下饿死。
4. **取消契约**：取消排队中的读者或写者会精确清除对应 `WaiterId`（在途授权回滚调用统一状态推进 `prepare_wake_action` / `dispatch_wake_action`）。若最后一个排队写者被取消，立即放行阻塞中的排队读者。
5. **顺序与公平性**：写者优先于新读者；排队写者严格 FIFO；阻塞读者在写者排空后批量放行。
6. **重入、关闭与故障语义**：
   - 同任务嵌套 `reader()` **允许重入**（即便有排队写者也直接放行以防自死锁）。
   - 同任务嵌套 `writer()`、持读锁升级 `writer()`、持写锁降级 `reader()` 一律 fail-fast 抛 `RuntimeError`。
   - 错任务退出守卫或重复调用守卫 `__aexit__` 抛 `RuntimeError`。
7. **观测属性与快照语义**：内部诊断属性（`_readers`、`_writers` 等）读取单一互斥锁下的原子 `snapshot()`，无副作用。
8. **明确不受保护范围（UB / Out of Scope）**：
   - **持续高并发写流下的读者饥饿**：写优先策略的明确设计取舍。
   - **跨子任务锁升级死锁**：任务 A 持 `reader()` 并等待子任务 B 去获取 `writer()` 必然永久死锁（UB）。
   - **跨任务传递/复用守卫对象**或**手动进入后忘记退出守卫**（永久死锁 = UB）。

### 3.8 `Semaphore`

1. **亲和等级与调用上下文**：`acquire()` 为 **T2**；`try_acquire()` 与 `release()` 为 **T1**（全 OS 线程安全）。
2. **生命周期与所有权**：**严格有界 `borrowed` 模型**。匿名许可计数器（不绑定任务身份）。构造参数要求 `max_value >= 0`（传入 `bool` 或负数抛 `TypeError` / `ValueError`）；允许构造 `Semaphore(0)` 作为永久无可用许可的零容量有界信号量。
3. **核心并发不变式**：
   - 单锁数学守恒律：始终满足 `0 <= borrowed <= max_value`（其中 `borrowed` 包含所有在持许可与在途 `granted_tickets`），且 `available = max_value - borrowed`。
   - `release()` 在**同一把 `parking_lot::Mutex`** 内原子完成：若 `borrowed == 0`（含 `Semaphore(0)` 或无在持许可时有等待者排队），立即抛 `ValueError("Semaphore released too many times")`；否则，要么直接将令牌过户给队头等待者（`granted_tickets.insert(w.id)`，`borrowed` 不变），要么递减 `borrowed -= 1`。
4. **取消契约**：排队中的 `acquire()` 被取消时调用 `cancel_waiter(ticket_id)`：尚未授牌则直接出队；若已在 `granted_tickets` 中则过户给下一名等待者或递减 `borrowed`。目标事件循环关闭时执行同等回滚。
5. **顺序与公平性**：严格 FIFO + 防插队（仅当 `borrowed < max_value && waiters.is_empty()` 时快路径与 `try_acquire` 成功）。
6. **重入、关闭与故障语义**：无 `close()`。超额 `release()`（`borrowed == 0`）严格抛 `ValueError`，彻底消除 TOCTOU 与上限击穿。
7. **观测属性与快照语义**：`value`（即 `max_value - borrowed`）与 `max_value` 为单锁时点读。
8. **明确不受保护范围（UB / Out of Scope）**：
   - **许可泄漏**：忘记调用 `release()` 或未使用 `async with sem:` 将永久耗尽许可（UB）。
   - **在他人合法持有许可期间错调 `release()`**：由于信号量采用匿名计数不识别持有者身份，当 `borrowed > 0` 时由非持有者错调 `release()` 会破坏配对平衡，并导致真实持有者稍后 `release()` 报错或提前放行其他任务（**调用方 UB**）。

### 3.9 `CapacityLimiter`

1. **亲和等级与调用上下文**：`acquire()` 为 **T2**；`try_acquire()`、`release()`、`total_tokens`（读写）、`total_capacity`、`available_capacity`、`borrowed_tokens`、`available_tokens` 与 `snapshot()` 为 **T1**。
2. **生命周期与所有权**：匿名、可动态调整总额度的整数令牌限流器。构造参数与 `total_tokens` 赋值严格要求**整数 `int >= 1`**（传入 `bool`、`float` 或 `<= 0` 抛 `TypeError` / `ValueError`）。
3. **核心并发不变式**：
   - 单锁状态 `(total_tokens: usize, borrowed: usize, waiters, granted_tickets)`：始终满足 `borrowed >= 0`。
   - 动态缩容至低于当前 `borrowed` 时不强杀已借出持有者；后续 `release()` 静默递减 `borrowed`（自然吸收赤字），直至 `borrowed < total_tokens` 才重新放行队列等待者。
   - 扩容 `total_tokens` 时至多在锁外唤醒 `total_tokens.saturating_sub(borrowed)` 名排队 FIFO 等待者。
4. **取消契约**：采用与 `Semaphore` 相同的 `WaiterId` + `granted_tickets` 守恒机制；在途授权被取消或目标 loop 关闭时回滚 `borrowed`，若仍满足 `borrowed < total_tokens` 则唤醒下一等待者。
5. **顺序与公平性**：严格 FIFO + 防插队（`borrowed < total_tokens && waiters.is_empty()`）。
6. **重入、关闭与故障语义**：`borrowed == 0` 时调用 `release()` 抛 `ValueError`。无 `close()`。
7. **观测属性与快照语义**：`snapshot()` 在单把锁内原子返回 `(total_tokens, available_tokens, borrowed_tokens)`（缩容赤字期间 `available_tokens = total_tokens - borrowed_tokens` 可为负）；`available_capacity = max(0, total_tokens - borrowed)`。单个独立属性间不保证跨属性原子性。
8. **明确不受保护范围（UB / Out of Scope）**：
   - **匿名借还错配**（漏还或多余 `release()`；务必优先使用 `async with limiter:`）。
   - **不调 `snapshot()` 而分别读多个属性**：并发扩缩容下分开读取的字段可能来自不同时刻。

### 3.10 `Event`

1. **亲和等级与调用上下文**：`set()` 与 `is_set()` 为 **T1**；`wait()` 为 **T2**。
2. **生命周期与所有权**：一次性、单调不可逆粘性广播事件（`False -> True`），**永久不提供 `clear()`**。
3. **核心并发不变式**：一旦 `set()` 将状态置为 `True`，`is_set()` 永久保持 `True`，所有已登记等待者在锁外被全部唤醒，后续一切 `wait()` 立即无阻塞返回。
4. **取消契约**：快路径在锁内检查 `is_set`；未触发时 `wait_or_register()` 注册 `WaiterId`。`wait()` 被取消时仅按自身 `WaiterId` 精准清理（即使刚撞上 `set()` 也安全无害）。
5. **顺序与公平性**：按登记顺序广播唤醒全部等待者。
6. **重入、关闭与故障语义**：`set()` 幂等可重复跨线程调用；广播时若部分等待者所属事件循环已关闭，自动安全跳过。
7. **观测属性与快照语义**：`is_set()` 为锁内原子读，与 `set()` / `wait()` 线性一致。
8. **明确不受保护范围（UB / Out of Scope）**：
   - **多轮复用或状态重置**：`Event` 不可重置；需要循环同步请使用 `Barrier`、`Condition` 或新建 `Event`。

### 3.11 `Condition`

1. **亲和等级与调用上下文**：`notify()` 与 `notify_all()` 为 **T1**（全线程安全，且调用瞬间不要求持有业务锁）；`acquire()`、`release()`、`__aenter__()`、`__aexit__()`、`wait()` 与 `wait_for()` 为 **T2**（通过底层 `Lock` 绑定至活跃 `asyncio.Task`）。
2. **生命周期与所有权**：可复用条件变量，永久绑定一把 `multiloop.Lock`（`__init__` 校验 `isinstance(lock, Lock)`，类型不符抛 `TypeError`；省略时自动新建 `Lock`）。
3. **核心并发不变式**：
   - 调用 `wait()` 与 `wait_for()` 入口**必须已持有 `self._lock`**（前置校验非持有任务立即抛 `RuntimeError`）。
   - `wait()` 在调用 `self._lock.release()` **之前** 先向 `RawAsyncCondition` 注册 `WaiterId`，彻底消除释锁与入队之间的丢失唤醒窗口。
   - `wait()` 无论正常返回还是抛出异常/`CancelledError`，退出前**必定已重新持有 `self._lock`**（通过 `CancelScope(shield=True)` 包裹的取消吸收重获锁循环完成）。
4. **取消契约**：
   - 挂起期间被取消时，调用 `cancel_or_forward(ticket_id)` 将 `notified_tickets` 中已分配但未消费的通知转发给下一名等待者。
   - 被唤醒后在重获 `self._lock` 阶段被取消时，`wait()` 坚持完成 `_reacquire_lock()`，调用 `forward_notify()` 避免通知丢失，随后重抛取消。
5. **顺序与公平性**：`RawAsyncCondition` 按 FIFO 排队；单次 `notify(n)` 在同一把锁内至多弹出 `min(n, 当前等待者数)` 个等待者（防止快速重入的单个等待者一次吞掉多枚通知）。
6. **重入、关闭与故障语义**：
   - `notify()` 不要求调用瞬间仍持 `self._lock`（支持“持锁改状态 -> 释锁 -> `notify()`”的防锁护送模式）。
   - `notify(n <= 0)` 安全空操作返回。
7. **观测属性与快照语义**：内部等待者计数仅供诊断。
8. **明确不受保护范围（UB / Out of Scope）**：
   - **未持有同一底层 `self._lock` 就修改共享谓词并调用 `notify()`**：将直接触发“谓词修改与 `wait()` 释锁入队竞态”导致经典丢失唤醒死锁，**明文不在保护范围内（调用方 UB）**。修改谓词必须使用 `async with cond:`。
   - **虚假唤醒或通知被抢占**：释放锁期间或重获锁前其他协程可能改变条件，调用方必须使用 `while not pred:` 循环或 `await cond.wait_for(...)`，严禁使用 `if not pred:`。
   - **取消清理重获锁遇到永久死锁**：若其他任务永久死锁不释放 `self._lock`，被取消的 `wait()` 也无法从 `_reacquire_lock()` 返回。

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

1. **亲和等级与调用上下文**：`abort()` 与 `reset()` 为 **T1**；`wait()` 为 **T2**。
2. **生命周期与所有权**：可循环使用的 `N` 方栅栏（`parties >= 1`，`<= 0` 抛 `ValueError`）。每轮满员自动推进 `generation` 并重置，直至损坏或中止。
3. **核心并发不变式**：
   - 单调代际计数器 `generation: u64` 将每个等待者严格绑定到其加入的那一轮。
   - 健康轮次第 `N` 方到达时原子推进 `generation`，为前 `N-1` 个等待者分别返回唯一到达序 `index = 0 .. parties - 2`，第 `N` 方直接返回 `index = parties - 1`（`is_leader == (index == 0)`）。
   - **触发前取消自动损坏**：本轮完成前任意一方被取消，`cancel_waiter(generation, ticket_id)` 原子将栅栏置为 `broken = True`、推进 `generation` 并以 `RuntimeError` 唤醒同轮全部其他等待者。
4. **取消契约**：
   - **触发前取消**：立即损坏栅栏并唤醒同轮伙伴抛 `RuntimeError`。
   - **触发后瞬间取消**：若第 `N` 方刚完成触发推进了 `generation`，某刚被唤醒的等待者在恢复前被取消，`cancel_waiter` 检测到代际已过时不损坏下一轮，该等待者自身抛 `CancelledError`，其余 `N-1` 方正常通过本轮。
5. **顺序与公平性**：到达序号 `index`（`0 .. parties - 1`）按获取底层锁顺序分配；`index == 0` 的 `BarrierWaitResult.is_leader` 为 `True`。
6. **重入、关闭与故障语义**：`abort()` 将栅栏置为损坏并唤醒当前等待者抛 `RuntimeError`；后续 `wait()` 立即抛 `RuntimeError` 直至调用 `reset()`。`reset()` 恢复健康状态同时以 `RuntimeError` 唤醒当前轮在等者。
7. **观测属性与快照语义**：`parties`、`broken`、`n_waiting` 均为单锁时点快照。
8. **明确不受保护范围（UB / Out of Scope）**：
   - **实际到达方长期少于 `parties` 且无超时/取消**：永久阻塞等待（UB）。
   - **损坏/中止后未调用 `reset()`**：后续 `wait()` 将立即失败。
   - **超过 `parties` 个任务并发冲击同一栅栏**：谁落入哪一轮具有非确定性。
   - **首达者（`index == 0`）所在循环在触发瞬间关闭**：该轮其余存活任务不会重选出新的 `is_leader == True`。

### 3.13 `AsyncWaitGroup`

1. **亲和等级与调用上下文**：`add()` 与 `done()` 为 **T1**；`wait()`、`holding()` 与 `track()` 为 **T2**（其中 `wg.track(coro)` 在调用点立即同步执行 `add(1)`）。
2. **生命周期与所有权**：仅允许在上一轮全部 `wait()` 返回后再顺序复用下一轮。所有正向计数增量须在等待前通过 `add(N)` 或即时入账的 `wg.track(coro)` 建立。
3. **核心并发不变式**：
   - 单锁保护 `(counter: usize, waiters, next_waiter_id)`：严禁下溢 `< 0` 或溢出 `usize`（违例立即抛 `RuntimeError`）。
   - 当 `done()` 或 `add(-n)` 将 `counter` 降至 `0` 时，在锁内原子摘除全部 `waiters` 并在锁外唤醒；`wait()` 若在锁内观察到 `counter == 0` 则立即返回。
   - **Go Happens-Before 铁律**：所有将计数从 `0` 推向正数的 `add(+n)` 调用，**必须 happens-before `wait()`**（派生前先调 `wg.add(N)`，或直接向 `tg.start_soon(...)` / `pool.submit(...)` 传入 `wg.track(coro)`）。
4. **取消契约**：取消 `wait()` 仅按 `WaiterId` 注销等待票据（`cancel_waiter_ticket`），不影响计数器与其他等待者。`track(coro)` 与 `async with wg.holding():` 均在 `finally:`（或 `.close()`）中保证执行 `done()`。
5. **顺序与公平性**：计数归零时所有已登记等待者并发唤醒。
6. **重入、关闭与故障语义**：下溢（对 `0` 调 `done()` 或 `add(-k)` 超过当前值）、溢出或传入 `bool` 均抛 `RuntimeError` / `TypeError`。向 `track()` 传非协程/非可调用对象抛 `TypeError`。
7. **观测属性与快照语义**：不公开用于控制流决策的可变计数器属性。
8. **明确不受保护范围（UB / Out of Scope）**：
   - **`add(+n)` 从 `0` 起步与 `wait()` 并发竞争**：`wait()` 可能在 `add(+n)` 前看到 `0` 并提前返回漏等任务（**调用方 UB**）。
   - **并发复用**：上一轮 `wait()` 尚未全部返回时就启动新一轮 `add(+n)`。
   - **创建 `wg.track(coro)` 后既不 `await`、也不提交、也不调 `.close()`**：因 `add(1)` 已同步执行且 3.14t 下 `__del__` 不能安全拿锁调 `done()`，丢弃未调度协程将永久泄漏计数并触发 `RuntimeWarning`。
   - **把 `async with wg.holding():` 当成派生前 `add` 的替代品**：`holding()` 在协程运行后才加计数，仅限外层已有前置计数保护时使用。

### 3.14 `AsyncOnce`

1. **亲和等级与调用上下文**：`do(fn, *args, **kwargs)` 为 **T2**；诊断状态 `_done` / `is_done` 为 **T1**。
2. **生命周期与所有权**：一次性不可逆初始化闩锁（`Init -> Executing -> DoneValue | DoneErr`）。一旦离开 `Init`，结果或错误在对象生命周期内永久缓存。
3. **核心并发不变式**：
   - 无论多少 OS 线程与事件循环并发调用 `do()`，**至多选举出 1 名 leader** 执行 `fn(*args, **kwargs)`。
   - 其余全部 follower 阻塞等待 leader 完成后共享结果，或在失败时各自抛出经去堆栈帧克隆后的异常（保留 `__cause__` / `__context__` 并避免跨线程竞写 `__traceback__`）。
   - **异常克隆强兜底**：即便 `_clone_exception()` 遇到不可克隆的自定义异常（如特殊 `__slots__`、抛错的 `__getattr__` 或 `BaseException`），`AsyncOnce` 也**必须存入兜底异常对象，绝不允许静默存入 `DoneValue(None)`**。
4. **取消契约**：
   - **Follower 取消**：仅清除该 follower 的 `WaiterId` 票据，不影响 leader 及其他等待者。
   - **Leader 取消**：leader 原样重抛 `asyncio.CancelledError`，同时将 `AsyncOnce` 永久定型为 `DoneErr(RuntimeError("AsyncOnce execution was cancelled"))` 并以此错误唤醒全部等待中 follower 及拒绝后续调用。
5. **顺序与公平性**：最先在 `Init` 态抢到 Rust `OnceInner` 锁的调用者成为 leader，其余进入 `waiters`。
6. **重入、关闭与故障语义**：不可重入；失败或取消后永久毒化，不提供重试。同时支持同步与异步 `fn`（同步异常同样在 `complete()` 前捕获缓存）。
7. **观测属性与快照语义**：`_done` / `is_done()` 为 `OnceInner` 锁下原子读。
8. **明确不受保护范围（UB / Out of Scope）**：
   - **在 `fn()` 内部递归调用同一 `once.do()`**：leader 等待自己释放锁，必然**永久自死锁（UB）**。
   - **指望失败/取消后再次调用能重试**：失败或取消即永久定型；如需可重试请新建 `AsyncOnce`。
   - **不同调用者传入不同 `fn` 或参数**：仅执行胜出 leader 的版本，其余调用者的参数被忽略。
   - **并发修改返回的共享可变对象**：共享可变返回值本身仍需调用方使用 `Lock` / `AsyncRWMutex` 等同步保护。

---

## 4. 审计分诊与变更治理协议

### 4.1 A / B / C 三分诊决策矩阵

任何并发 Bug 反馈、代码审计结论或新需求在动代码前，必须先按本矩阵完成归类：

| 分类 | 定义 | 必须动作 | 严禁动作 |
|---|---|---|---|
| **A 类（契约内库缺陷）** | 调用方完全遵守第 1 节六条宪法与第 3 节八维契约，仍发生数据竞争、死锁、丢唤醒、令牌泄漏或不变式破坏。 | **P0 必修**：先构造确定性最小复现测试（`--count=50` 稳定失败），按[第 5 节](#5-内部实现不变量与修改前检查清单)修复并验证 Rust 与 Python 门禁。 | 跳过复现测试；未定位被破坏不变式前盲目试错。 |
| **B 类（契约外调用方 UB）** | 场景违背宪法 1–6 或命中第 8 维（`明确不受保护范围`）。 | **严禁新增复杂兜底状态机**。要么在入口添加 $O(1)$ fail-fast `RuntimeError`/`ValueError` 拦截，要么直接引用 `SEMANTICS_ZH.md` 对应章节驳回。 | 加弱引用自动收尸、双轨补丁或复杂恢复分支导致核心状态机膨胀。 |
| **C 类（契约空白/歧义）** | `SEMANTICS_ZH.md` 与 `API_ZH.md` 间存在未定义行为或表述冲突。 | **先修订语义契约文档并拍板定案**，随后再统一对齐代码与文档。 | 先改代码实现再倒推补写文档。 |

### 4.2 强制验证门禁

1. **Rust 状态机守恒单元测试（`src/tests.rs`）**：每一个 Rust 同步原语（`RawTaskCancelState`、`NativeWorkerPool`、`RawAsyncChannel`、`RawAsyncWaitGroup`、`RawAsyncRWMutex`、`RawAsyncLock`、`RawAsyncSemaphore`、`RawAsyncCapacityLimiter`、`RawAsyncEvent`、`RawAsyncCondition`、`RawAsyncBarrier`、`RawAsyncOnce`）必须在 `src/tests.rs` 具备直接单测，验证取消、目标循环关闭回滚与边界迁移下的守恒方程。
2. **定向并发压力测试（`--count=50`）**：改动并发路径必须在目标测试文件或函数上跑满 `--count=50`（禁止跨全量套件并发压测）。
3. **文档一致性门禁（`tests/test_docs.py`）**：强制校验 `multiloop.__all__` 在 `API.md` 与 `SEMANTICS.md` 的 100% 符号覆盖、每个组件 8 维章节完整、Python 代码块可通过 `ast.parse()` 解析以及中英文结构完全镜像。

---

## 5. 内部实现不变量与修改前检查清单

### 5.1 Rust 核心并发边界与内存序

| 组件 | 锁保护与线程边界 | 核心内部不变量与内存序 |
|---|---|---|
| `NativeWorkerPool`（`src/pool.rs`） | Flume 全局/本地队列；每 Worker 专属 `Mutex<VecDeque>`；`idle_mask: Box<[AtomicU64]>` | 4 层 `pop_work` 消费 + `PollerGuard` RAII（`num_polling` 用 `Relaxed`）；Dekker Store-Load 同步在 `idle_mask` 上使用 `SeqCst` 并在 `claim_one_idle_worker()` 中执行 `fence(Ordering::SeqCst)`；`is_closed` 使用 `Release`/`Acquire`；关闭排空彻底校验全局、本地与缓存队列均为空。 |
| `RawAsyncChannel`（`src/channel.rs`） | `parking_lot::Mutex<ChannelState>`；全线程收发/关闭 | 防插队 FIFO 配对 `WaiterId (u64)` 票据（`src/waiter.rs`）、`in_flight_putters`/`in_flight_getters` 预留记账、锁外 `call_soon_threadsafe` 唤醒，以及取消或目标事件循环关闭时的自动令牌转发。 |
| `RawAsync*` 同步原语（`src/sync.rs`、`src/waitgroup.rs`、`src/rwlock.rs`） | 每个原语一把单一 `parking_lot::Mutex`；全线程唤醒/注册 | 快路径与持锁登记共锁互校验；`WaiterId` 票据杜绝 ABA；`Barrier` 额外校验单调 `generation`；`Condition` 先登记等待票据再释锁，并在取消时经 `_reacquire_lock` 与 `forward_notify()` 守恒通知。 |
| `RawTaskCancelState`（`src/cancel.rs`） | `parking_lot::Mutex<TaskCancelInner>` + `AtomicBool`/`AtomicU64` 快读缓存 | 宿主任务压栈/出栈并停靠 `WaiterEntry`（直存 `_multiloop_cancel_state` 属性，slots 代理回落至 `WeakKeyDictionary`）；任意线程可调 `cancel_scope()` 并在锁外派发唤醒。 |
| `AtomicMetrics`（`src/metrics.rs`） | `#[repr(align(64))] PaddedAtomic` 计数器 | 按 64 字节缓存行对齐填充的 `Relaxed` 原子计数器，消除多核伪共享。 |

### 5.2 高频竞态陷阱与修改前检查清单

**核心避坑模式**：
- **防丢唤醒（快路径 vs 加锁）**：快路径未命中后必须在同一把提取唤醒的 `parking_lot::Mutex` 下重新检查条件，并在释放锁**之后**调用 `loop.call_soon_threadsafe(...)`（`src/waiter.rs`）。
- **取消路径重获锁与票据 ABA**：涉及取消期异步清理（`Condition._reacquire_lock`、`TaskGroup` 排空、`wait_cancellable`）必须处于屏蔽或取消吸收重试循环下；等待者注销必须校验 `WaiterId`（`Barrier` 还须校验 `generation`）并转发在途授权或通知。
- **严禁持锁外调与跨锁死锁**：持锁期严禁调用 `call_soon_threadsafe`、`coro.close()`、获取下一层锁或 `await`（严格遵守宪法 6 单向锁序）。保持指标 64 字节对齐与无锁唤醒路径的 `SeqCst` 内存屏障。

**修改前强制检查清单**：
- [ ] 已明确判定问题归类为 **A 类**（契约内缺陷）、**B 类**（调用方 UB -> fail-fast 拦截或按第 3 节驳回）或 **C 类**（先修改 `SEMANTICS*.md`）。
- [ ] 等待登记、快路径重检与唤醒摘取共属同一互斥锁，`call_soon_threadsafe` / `coro.close()` 严格位于锁外。
- [ ] 取消与目标环关闭路径校验 `WaiterId`（`Barrier` 含 `generation`）并转发或回滚在途授权/预留。
- [ ] `src/tests.rs` 已补充 Rust 状态机守恒单测，且 Python 最小确定性复现测试已在目标单文件通过 `pytest ... --count=50` 压测。
- [ ] 公开签名、`__init__.pyi` 与中英文文档（`API*.md`、`SEMANTICS*.md`、`CHANGELOG.md`）已同步更新（`make lint` 与 `make test-docs` 全绿）。

---

## 6. 相关文档

- [API_ZH.md](API_ZH.md) — 完整 API 参考手册与原语选型速查表
- [CHANGELOG.md](../CHANGELOG.md) — 版本发布历史（包含 `v0.2.0` 破坏性语义收紧与 A 类缺陷修复明细）
- [AGENTS.md](../AGENTS.md) — AI 代理开发导航与仓库结构摘要
