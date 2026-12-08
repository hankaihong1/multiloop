# multiloop API 参考（中文版）

**[English](API.md)**

`multiloop`（`v0.2.0`）完整 API 参考手册：面向 Python 3.14t（Free-Threaded / 无 GIL）的多事件循环引擎与 Go 风格并发工具包。

- 规范性并发契约与未定义行为（UB）边界：[SEMANTICS_ZH.md](SEMANTICS_ZH.md)
- 可直接运行的独立示例脚本：[examples/README_ZH.md](../examples/README_ZH.md)

---

## 目录

- [原语选型速查](#原语选型速查)
- [核心引擎](#核心引擎)
- [顶层函数](#顶层函数)
- [Golang 风格通道与多路复用](#golang-风格通道与多路复用)
- [任务管理](#任务管理)
- [同步与控制原语](#同步与控制原语)
- [异常](#异常)

---

## 原语选型速查

| 使用场景 | 推荐 API | 核心特性 |
|---|---|---|
| 跨工作线程事件循环并行执行 | `EventLoopThreadPool` / `create_pool()` / `run_in_pool()` | 无锁全局队列 + 工作窃取（`pin_to` 指定 Worker 亲和性） |
| 批量提交池任务 | `pool.submit_many()` / `TaskGroup(pool=pool)` | 单周期批量派发；`TaskGroup` 提供结构化排空与异常聚合 |
| 跨线程 Go 风格消息通道 | `Channel` / `SendChannel` / `ReceiveChannel`（`ch.split()`） | Rust 防插队 FIFO；`ReceiveChannel` 为严格只读视图 |
| 多通道竞争就绪选择（`select`） | `select_channel(*channels, timeout=..., default=...)` | 首个就绪通道胜出；传入 `default` 即非阻塞轮询 |
| 结构化并发育儿室（Nursery） | `TaskGroup`（`start_soon` / `start`、`TaskHandle`、`TaskState`、`TaskStatus`） | 退出栅栏保证所有本地及池内子任务物理彻底结束 |
| 协作式任务取消与截止时间 | `CancelScope`、`fail_after`、`fail_at`、`move_on_after`、`move_on_at` | 纯 Rust 取消栈（`sleep`、`wait_cancellable`、`checkpoint`、`current_effective_deadline`） |
| 跨线程树形级联取消上下文 | `AsyncContext` | 同时作用于 `submit()` 与关联 `TaskGroup` 的广播取消树 |
| 互斥锁 / 读写锁 | `Lock` / `AsyncRWMutex` | 任务绑定（`Lock` 不可重入；`AsyncRWMutex` 采用写优先） |
| 有界并发许可与限流 | `Semaphore` / `CapacityLimiter` | 严格 FIFO；`CapacityLimiter` 支持运行期整型动态扩缩容与 `snapshot()` |
| 一次性粘性广播事件标志 | `Event` | 单次不可逆置位（永久无 `clear()`） |
| 条件变量（配合锁与谓词） | `Condition` | 读写谓词与 `wait()` 必须持有配对 `Lock`；`notify()` 无需持锁 |
| N 方循环同步栅栏 | `Barrier` / `BarrierWaitResult` | 每轮满员自动重开；任意等待者中途取消自动损坏本轮防死锁 |
| 一组并发任务完成同步 | `AsyncWaitGroup` | Go `sync.WaitGroup`（`add()` 须 happens-before `wait()`，支持 `track()` / `holding()`） |
| 并发下严格只执行一次并缓存结果 | `AsyncOnce` | 至多一名 leader 执行；结果或去堆栈克隆异常共享给全部调用方 |
| 结构化日志与异常体系 | `get_logger`、`set_log_level`、`MultiloopError` 继承体系 | `ChannelClosedError`、`ThreadPoolClosedError`、`TimeoutError`、`WouldBlock` |

---

## 核心引擎

### `EventLoopThreadPool`

多事件循环线程池（控制与提交为 `T2`；返回的 `asyncio.Future` 为 `T3`）。每个工作 OS 线程运行独立的 `asyncio` 事件循环，从无锁全局 `flume` 队列拉取并窃取任务（指定 `pin_to` 时走对应本地队列）。

```text
EventLoopThreadPool(
    options: PoolOptions | None = None,
    num_threads: int | None = None,
    loop_factory: Callable[[], asyncio.AbstractEventLoop] | None = None,
)
```

- **`num_threads`** (*int | None*)：物理 Worker 线程数（省略时取 `os.cpu_count() or 4`；须 $\ge 1$）。
- **`loop_factory`** (*Callable | None*)：创建各 Worker 事件循环的工厂（默认为 `asyncio.new_event_loop`）。
- **`options`** (*PoolOptions | None*)：提供默认 `num_threads` 与 `loop_factory` 的配置对象。

#### 方法与属性
- **`is_running` -> `bool`**：仅当池处于 `RUNNING` 态时为 `True`（`STARTING`、`CLOSING`、`CLOSED` 均为 `False`）。
- **`num_threads` -> `int`**：已配置的 Worker 数量。
- **`async start()` -> `None`**：启动所有 Worker 线程与分发器。池已关闭或已中止时抛 `ThreadPoolClosedError`。
- **`async close(timeout: float | None = None)` -> `None`**：停止接收新任务，在 `timeout` 秒内排空在途与排队任务（`None` 默认 `5.0` 秒；`NaN` / `-inf` 抛 `ValueError`；`+inf` 无限等待），随后强制停环。从池自身 Worker 线程调用立即抛 `RuntimeError`。关闭/中止后不可重启。
- **`async abort()` -> `None`**：不等待排空直接强停所有 Worker 循环，未执行工作以 `ThreadPoolClosedError` 失败。在池自身 Worker 内调用立即抛 `RuntimeError`。
- **`async wait_closed()` -> `None`**：等待池彻底停止（未运行时立即返回）。
- **`submit(target, *args, pin_to=None, cancel_scope=None, **kwargs)` -> `asyncio.Future`**：提交协程函数、协程对象或同步可调用体，提交时自动捕获 `contextvars.copy_context()`。`pin_to` 指定 Worker 下标 `[0, num_threads)` 或池管理的事件循环；`cancel_scope` 将未使用过的 `CancelScope` 排他绑定到远端工作协程。取消返回的 `Future` **不会**取消远端任务，需通过 `CancelScope`、`TaskGroup(pool=pool)` 或 `AsyncContext`。池已关闭抛 `ThreadPoolClosedError`，`pin_to` 越界抛 `ValueError`，传入裸 `asyncio.Future` 或向协程对象传参抛 `TypeError`，传入已激活/复用 `CancelScope` 抛 `RuntimeError`。
- **`submit_many(targets, cancel_scope=None)` -> `list[asyncio.Future]`**：单次调度批量入全局队列。`cancel_scope` **仅支持** `len(targets) <= 1`（否则抛 `ValueError`）。
- **`get_metrics()` -> `dict[str, Any]`**：返回包含 `is_running`、`thread_count`、`completed_tasks`、`active_tasks` 等指标的时点快照字典。
- **`async with EventLoopThreadPool(...) as pool:`**：进入时自动 `start()`，退出时自动 `close()`。

---

### `PoolOptions`

携带 `EventLoopThreadPool` 默认配置项的 dataclass：

```text
PoolOptions(
    num_threads: int = 0,
    loop_factory: Callable[[], asyncio.AbstractEventLoop] | None = None,
)
```

`num_threads=0` 表示通过 `os.cpu_count()` 自动检测 CPU 核心数。

---

## 顶层函数

### `create_pool`

```text
async def create_pool(
    num_threads: int = 0,
    options: PoolOptions | None = None,
    **kwargs: Any,
) -> EventLoopThreadPool
```

创建并**启动**一个 `EventLoopThreadPool`（`num_threads=0` 自动检测核心数）。

### `run_in_pool`

```text
async def run_in_pool(coro: Any, *args: Any, num_threads: int = 0, **kwargs: Any) -> Any
```

一次性便捷函数：创建池、以专属 `CancelScope` 提交并等待 `coro(*args, **kwargs)`，退出时在屏蔽下关闭池。

### `checkpoint`

```text
async def checkpoint() -> None
```

检查当前任务的纯 Rust 取消栈（`RawTaskCancelState`），若存在活跃且未被屏蔽的已取消 scope 则抛 `asyncio.CancelledError`。水平触发，全程绝不读写或修改 CPython `task.cancelling()`。

### `sleep`

```text
async def sleep(delay: float) -> None
```

订阅当前任务 `CancelScope` 栈的可取消休眠。在 `CancelScope` / `TaskGroup` 内请优先用它替代 `asyncio.sleep()`，以便取消或超时立即唤醒中断。`NaN` 或 `-inf` 抛 `ValueError`；有限 `delay <= 0` 执行 `await checkpoint()`；`+inf` 挂起直至被取消。

### `wait_cancellable`

```text
async def wait_cancellable(awaitable: Awaitable[_T]) -> _T
```

将外部 `asyncio` 可等待对象（如 `asyncio.sleep` 或第三方异步 I/O 协程）桥接到当前 `CancelScope` 栈。若活跃 scope 被取消，立即取消并清理子任务。

```python
async with fail_after(0.05):
    await wait_cancellable(asyncio.sleep(10))
```

### `fail_after`

```text
def fail_after(seconds: float) -> CancelScope
```

返回 `FAIL_AFTER` 模式的 `CancelScope`：相对超时到期时抛出 `multiloop.TimeoutError`（`NaN` / `-inf` 抛 `ValueError`）。外部 CPython `task.cancel()` 仍按 `asyncio.CancelledError` 原样传播。

### `move_on_after`

```text
def move_on_after(seconds: float) -> CancelScope
```

返回 `MOVE_ON` 模式的 `CancelScope`：静默吸收自身到期取消并置 `scope.cancelled_caught = True`，不吞掉外部 `task.cancel()` 或外层 scope 取消。

### `fail_at`

```text
def fail_at(deadline: float) -> CancelScope
```

基于绝对单调 `loop.time()` 截止时间的 `fail_after` 等价形式。

### `move_on_at`

```text
def move_on_at(deadline: float) -> CancelScope
```

基于绝对单调 `loop.time()` 截止时间的 `move_on_after` 等价形式。

### `current_effective_deadline`

```text
def current_effective_deadline() -> float
```

自内向外扫描当前任务的活跃 `CancelScope` 栈（遇到活跃 `shield=True` 即停），返回最紧的有效单调截止时间；无截止时间返回 `float("inf")`。

### `get_logger`

```text
def get_logger(name: str | None = None) -> logging.LoggerAdapter[Any]
```

返回 `"multiloop"`（或 `"multiloop.<name>"`）命名空间的结构化日志适配器，自动注入 `task_id` 与 `span` 字段。

### `set_log_level`

```text
def set_log_level(level: int) -> None
```

设置 `"multiloop"` 根 logger 的最低日志级别（例如 `logging.INFO`）。

---

## Golang 风格通道与多路复用

### `Channel`

基于 Rust `RawAsyncChannel`（`parking_lot::Mutex<ChannelState>`）的高性能跨线程防插队 FIFO 通道。`maxsize == 0` 表示无界通道；负数抛 `ValueError`；`bool` 或非整型抛 `TypeError`。

```text
Channel(maxsize: int = 0)
```

- **`async send(item: Any, timeout: float | None = None)` -> `None`**：发送元素，通道满时挂起。`NaN` / `-inf` 前置抛 `ValueError`；已关闭抛 `ChannelClosedError`；超时抛 `TimeoutError`。
- **`send_sync(item: Any, timeout: float | None = None)` -> `None`**：非事件循环工作线程专用同步阻塞发送（在运行中事件循环线程调用抛 `RuntimeError`）。
- **`async recv(timeout: float | None = None)` -> `Any`**：接收元素（关闭且排空抛 `ChannelClosedError`，超时抛 `TimeoutError`）。
- **`recv_sync(timeout: float | None = None)` -> `Any`**：非事件循环工作线程专用同步阻塞接收（在运行中事件循环线程调用抛 `RuntimeError`）。
- **`try_send(item: Any)` -> `bool`**：非阻塞发送；满或有排队写入者时返回 `False`（已关闭抛 `ChannelClosedError`）。
- **`try_recv()` -> `Any`**：非阻塞接收（空开抛 `WouldBlock`，关闭且排空抛 `ChannelClosedError`）。
- **`qsize()` -> `int`、`empty()` -> `bool`、`full()` -> `bool`、`is_closed` -> `bool`、`maxsize` -> `int`**：时点只读观测接口。
- **`close()` -> `None`**：幂等关闭；立即唤醒挂起 `putters` 报 `ChannelClosedError`，保留已缓冲与在途元素直至读空后再唤醒其余 `getters` / `select_watchers`。
- **`split()` -> `tuple[SendChannel, ReceiveChannel]`**：拆分为轻量方向视图对（非引用计数句柄）。
- **`__aiter__()` / `__anext__()`**：支持 `async for item in ch:` 异步迭代至关闭排空。

### `SendChannel`

通道的只发视图（Go `chan<- T` 风格）。

- 方法与属性：`send(item, timeout=None)`、`send_sync(item, timeout=None)`、`try_send(item)`、`close()`、`is_closed`、`maxsize`、`full()`，以及 `async with send_ch:`（退出时自动关闭通道）。

### `ReceiveChannel`

通道的严格只读视图（Go `<-chan T` 风格）。**不暴露 `close()`**，也不提供异步上下文管理器（`__aenter__` / `__aexit__`）。

- 方法与属性：`recv(timeout=None)`、`recv_sync(timeout=None)`、`try_recv()`、`is_closed`、`empty()`、`qsize()` 与 `__aiter__()` / `__anext__()`。

### `select_channel`

```text
async def select_channel(
    *channels: Any,
    timeout: float | None = None,
    default: Any = ...,
) -> Any
```

多通道 Go `select` 风格多路复用（`T2`）。返回 `(winning_channel, value)`；传入 `default` 时执行非阻塞轮询。

- 第一阶段按线程本地轮转索引探测，因此**参数位置顺序不提供优先级**。
- 已关闭但仍含缓冲数据的通道仍可被选中；单个已关闭且排空的通道会被忽略，当**所有**传入通道均已关闭且排空时抛 `ChannelClosedError`。
- 空通道列表、重复通道对象、混用 `timeout` 与 `default` 或非法 `timeout`（`NaN` / `-inf`）抛 `ValueError`；等待超时抛 `TimeoutError`。

---

## 任务管理

### `TaskGroup`

结构化并发育儿室（`T3`、单次使用、物理绑定到进入它的宿主 `AbstractEventLoop`）。保证离开 `async with TaskGroup():` 前所有本地及线程池子任务均已物理终结。

```text
TaskGroup(
    name: str | None = None,
    max_concurrency: int | None = None,
    limiter: CapacityLimiter | None = None,
    pool: EventLoopThreadPool | None = None,
)
```

- **`max_concurrency`** (*int | None*)：正整数并发上限（`>= 1`，拒绝 `bool` / `<= 0`，且不能与 `limiter` 共用），内部自动创建 `CapacityLimiter`。
- **`limiter`** (*CapacityLimiter | None*)：外部共享的 `CapacityLimiter` 实例。
- **`pool`** (*EventLoopThreadPool | None*)：将子任务派发到工作线程池执行，同时保留退出排空与异常组聚合保证。
- **`start_soon(coro_fn, *args)` -> `TaskHandle` / `async start(coro_fn, *args)` -> `TaskHandle`**：仅在活跃期可派生（未进入、已退出、已失败或跨 Loop 调用均抛 `RuntimeError`）。`start()` 将 `TaskStatus` 作为首参注入并阻塞至子任务调用 `task_status.started()`。
- **`cancel_all()` -> `None`**：全线程安全（`T1`）取消整个任务组及活跃子任务。
- 子任务非取消异常会触发兄弟取消，并单异常原样抛出或多异常聚合为 `BaseExceptionGroup`；子任务 `CancelledError` 仅静默结束自身。

### `TaskHandle`

物理绑定于宿主 `TaskGroup` 事件循环（`T3`）的子任务句柄，由 `start_soon()` 与 `start()` 返回。任何属性读取与 `await handle` 必须在宿主事件循环内完成（跨 Loop/线程抛 `RuntimeError`）。

- **`status` -> `TaskState`**：`PENDING`、`STARTED` 或 `FINISHED`。
- **`result` -> `Any`**：任务返回值（未完成抛 `RuntimeError`，已取消抛 `asyncio.CancelledError`）。
- **`exception` -> `BaseException | None`**：异常对象或 `None`（未完成抛 `RuntimeError`，已取消抛 `asyncio.CancelledError`）。
- **`await handle`**：等待子任务结束并返回结果或重抛异常。

### `TaskState`

`TaskHandle.status` 的枚举类型：`TaskState.PENDING`、`TaskState.STARTED`、`TaskState.FINISHED`。

### `TaskStatus`

配合 `TaskGroup.start(coro_fn, *args)` 传给子任务首参的状态协议对象。

- **`started()` -> `None`**：全线程安全（`T1`）、仅可调用一次（重复调用抛 `RuntimeError`），解除 `TaskGroup.start()` 阻塞。

### `CancelScope`

单次使用、任务绑定（`T4`）的纯 Rust `RawTaskCancelState` 取消作用域，全程不修改 CPython `task.cancelling()`。须在同一 `asyncio.Task` 内严格 LIFO 进出（复用、跨任务退出或乱序退出抛 `RuntimeError`）。

```text
CancelScope(deadline: float = float("inf"), shield: bool = False)
```

- **`deadline` -> `float`**（可读写，`T1`）：基于 `loop.time()` 的绝对单调截止时间，动态赋值可重调定时器。
- **`shield` -> `bool`**（可读写，`T1`）：遮蔽外层 `CancelScope` 取消与截止时间（**不**屏蔽外部 CPython `task.cancel()`）。
- **`cancel_called` -> `bool`**（`T1`）：已调用 `cancel()` 或截止时间已到时为 `True`。
- **`cancelled_caught` -> `bool`**（`T1`）：仅当 `MOVE_ON` 作用域吸收自身取消后为 `True`。
- **`cancel()` -> `None`**（`T1`）：线程安全幂等取消，通过 `call_soon_threadsafe` 唤醒挂起等待者。

---

## 同步与控制原语

### `Lock`

任务所有权严格绑定的非重入 FIFO 异步互斥锁（`T2`）。请始终配合 `async with lock:` 使用——漏调 `release()` 属调用方 UB，绝不静默自动回收死持有者。

- **`async acquire()`、`try_acquire() -> bool`、`release()`**：跨线程 FIFO（同任务重入、错任务释放或未加锁释放抛 `RuntimeError`）。
- **`locked -> bool`、`owner -> asyncio.Task | None`**：零副作用时点只读观测属性。

### `Semaphore`

严格有界 `borrowed` 计数的 FIFO 异步信号量（`0 <= borrowed <= max_value`，匿名许可）。`max_value` 须为 `int >= 0`（拒绝 `bool` 与负数）。

- **`async acquire()`**（`T2`）、**`try_acquire() -> bool`**（`T1`）、**`release()`**（`T1`，`borrowed == 0` 时原子抛 `ValueError`）。
- **`value -> int`、`max_value -> int`**：时点只读观测属性。

### `CapacityLimiter`

支持运行期动态扩缩容的严格整型容量限流器（`total_tokens: int >= 1`，拒绝 `bool`、浮点数与 `<= 0`）。

- **`async acquire()`**（`T2`）、**`try_acquire() -> bool`**（`T1`）、**`release()`**（`T1`，`borrowed == 0` 时抛 `ValueError`）。
- **`total_tokens`**（可读写）、**`total_capacity`、`available_tokens`**（缩容赤字期间可为负）、**`available_capacity`**（`max(0, total - borrowed)`）、**`borrowed_tokens`**：单点只读属性。
- **`snapshot() -> tuple[int, int, int]`**：单锁内原子一致地读取 `(total_tokens, available_tokens, borrowed_tokens)`。

### `Event`

单次不可逆粘性广播标志（`is_set`、`set()` 为 `T1`；`async wait()` 为 `T2`），永久无 `clear()`。

### `Condition`

配对绑定 `multiloop.Lock` 的 FIFO 异步条件变量（传入非 `Lock` 抛 `TypeError`）。读写谓词与调用 `wait()` / `wait_for(predicate)` 时必须持有锁；`notify(n=1)` 与 `notify_all()` 为 `T1` 且无需持锁。

### `Barrier`

循环 N 方异步栅栏（`parties: int >= 1`，拒绝 `bool` 与 `<= 0`）。`wait()` 返回 `BarrierWaitResult`；`abort()` 与 `reset()`（`T1`）以 `RuntimeError` 唤醒当前轮等待者。任意等待者在触发前被取消均会自动将栅栏置为 `broken = True` 并唤醒同轮同伴报 `RuntimeError`。

- 属性：`parties -> int`、`broken -> bool`、`n_waiting -> int`。

### `BarrierWaitResult`

`Barrier.wait()` 返回值：

- **`parties -> int`**：本轮栅栏总参与方数。
- **`index -> int`**：`0 .. parties - 1` 的到达序号（`0` 为首达者，`parties - 1` 为触发放行的最后一方）。
- **`is_leader -> bool`**：仅当 `index == 0` 时为 `True`。

### `AsyncContext`

树状级联取消上下文（`parent`、`is_cancelled`、`cancel()`、`task_group()` 为 `T1`；`submit()` 为 `T2`）。`async with ctx:` 退出时自动调用 `cancel()`。直接 `cancel()` 仅发信号不等待裸 `submit()` 任务完成；需要退出排空请用 `ctx.task_group(pool=pool)`。`ctx.submit()` 禁止外部传入 `cancel_scope=`（抛 `TypeError`）。

### `AsyncWaitGroup`

Go `sync.WaitGroup`（`add(delta=1)`、`done()` 为 `T1`；`wait()`、`holding()`、`track(coro)` 为 `T2`）。拒绝 `bool` 增量（`TypeError`）与计数器下溢（`RuntimeError`）。将计数从 `0` 推向正数的 `add()` 必须 **happens-before `wait()`**；建议通过 `wg.track(coro)`（调用即 `add(1)` 并在 `finally:` 自动 `done()`）启动被跟踪任务（`v0.2.0` 已移除 `wrap()`）。

### `AsyncOnce`

单次执行结果缓存闩锁（`await once.do(fn, *args, **kwargs)`，`T2`）。至多一名 leader 执行 `fn`；其他调用方获得缓存返回值或去堆栈帧克隆后的异常。若 leader 被取消，leader 原样重抛 `CancelledError`，其余及后续调用方一律收到 `RuntimeError("AsyncOnce execution was cancelled")`。

### `AsyncRWMutex`

写优先读写锁（`reader()`、`writer()` 为 `T2`；返回的上下文守卫为 `T4`）。允许多个并发读者（同任务 `reader()` 可重入）或唯一写者；有排队写者时会阻塞新非重入读者。写者重入、读升级写、写降级读、跨任务退出守卫或守卫复用均立即抛 `RuntimeError`。

---

## 异常

### `MultiloopError`

所有 `multiloop` 专属异常的基类（继承自 `Exception`）。

### `ChannelClosedError`

`ChannelClosedError(MultiloopError)` —— 操作已关闭（或已关闭且排空）的 `Channel` 时抛出。

### `ThreadPoolClosedError`

`ThreadPoolClosedError(MultiloopError, RuntimeError)` —— 向正在关闭或已关闭的 `EventLoopThreadPool` 启动或提交任务时抛出。

### `TimeoutError`

`TimeoutError(MultiloopError)` —— `fail_after`、`fail_at`、`Channel.send`/`recv` 与 `select_channel` 超时到期时抛出。

### `WouldBlock`

`WouldBlock(MultiloopError)` —— `Channel.try_recv()` 在无立即可读缓冲数据时抛出。
