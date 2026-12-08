# multiloop: 面向 Python 3.14t 的多事件循环并发引擎与工具包

[![CI](https://img.shields.io/github/actions/workflow/status/hankaihong1/multiloop/ci.yml)](https://github.com/hankaihong1/multiloop/actions/workflows/ci.yml)
[![Python 3.14t](https://img.shields.io/badge/Python-3.14t%20Free--Threaded-blue.svg)](https://www.python.org/)
[![Rust Core](https://img.shields.io/badge/Rust-Core-orange.svg)](https://www.rust-lang.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

> **面向 Python 3.14t（Free-Threaded / 无 GIL）的高性能多事件循环并发引擎与 Go 风格并发工具包，底层由 Rust 核心（`PyO3` + `flume` + `parking_lot`）驱动。**

**[English Version (英文原版)](README.md)**

---

## 目录

- [1. 安装指南](#1-安装指南)
- [2. 性能指标与基准测试](#2-性能指标与基准测试)
- [3. 核心 API 编程用法](#3-核心-api-编程用法)
- [4. 架构原理与开发者指南](#4-架构原理与开发者指南)
- [5. 并发契约与相关文档](#5-并发契约与相关文档)

---

## 1. 安装指南

依赖 **Python `>= 3.14t`**（自由线程 / 无 GIL）、**`uv`** 与 **Stable Rust 工具链**（[rustup](https://rustup.rs)）以编译 `_multiloop_core` 扩展。

```bash
uv add multiloop
git clone https://github.com/hankaihong1/multiloop.git && cd multiloop
make sync && make develop
```

---

## 2. 性能指标与基准测试

`multiloop` 通过每工作线程独立的事件循环实现跨物理 CPU 核心的无 GIL 线性扩展。

*Apple M1（8 核、8GB 内存、Python 3.14.6 Free-Threaded No-GIL、release 编译模式）：*

| 工作负载 (Benchmark 压测场景) | 1 个 Worker Loop | 4 个 Worker Loop | 8 个 Worker Loop | 最高加速比 |
|---|---|---|---|---|
| **CPU 密集任务调度 (40 × 200 万次运算)** | 2.88 s | 0.79 s | **0.60 s** | **4.83x** |
| **跨线程通道收发吞吐 (100k 消息)** | 185k msgs/s | 340k msgs/s | **410k msgs/s** | **2.21x** |

```bash
uv run python benchmarks/bench_multithread_loops.py
uv run python benchmarks/benchmark_pull_model.py
```

---

## 3. 核心 API 编程用法

### 1. 多核事件循环线程池

```python
import asyncio
import multiloop


async def heavy_task(x: int) -> int:
    await asyncio.sleep(0.01)
    return x * 2


async def main() -> None:
    async with multiloop.EventLoopThreadPool(num_threads=4) as pool:
        fut = pool.submit(heavy_task, 42)
        print(f"计算结果: {await fut}")


if __name__ == "__main__":
    asyncio.run(main())
```

### 2. Go 风格通道通信与 select_channel

```python
import asyncio
import multiloop


async def main() -> None:
    ch1 = multiloop.Channel(maxsize=10)
    ch2 = multiloop.Channel(maxsize=10)

    async def producer() -> None:
        await ch1.send("来自 Worker A 的消息")

    asyncio.create_task(producer())

    selected_ch, val = await multiloop.select_channel(ch1, ch2)
    print(f"接收到数据: {val}")


if __name__ == "__main__":
    asyncio.run(main())
```

### 3. 使用 AsyncWaitGroup 进行组任务同步

```python
import asyncio
import multiloop


async def worker(name: str, wg: multiloop.AsyncWaitGroup) -> None:
    await asyncio.sleep(0.02)
    print(f"worker {name} 完成")


async def main() -> None:
    wg = multiloop.AsyncWaitGroup()

    async with multiloop.EventLoopThreadPool(num_threads=4) as pool:
        for i in range(5):
            pool.submit(wg.track(worker(f"task-{i}", wg)))
        await wg.wait()


if __name__ == "__main__":
    asyncio.run(main())
```

### 4. 使用 TaskGroup 与超时控制结构化并发

```python
import asyncio
import multiloop


async def fetch(name: str, delay: float) -> str:
    await multiloop.sleep(delay)
    return f"{name}: ok"


async def main() -> None:
    try:
        async with multiloop.fail_after(0.1):
            async with multiloop.TaskGroup() as tg:
                h1 = tg.start_soon(fetch, "fast", 0.01)
                h2 = tg.start_soon(fetch, "slow", 0.5)
            print(await h1, "|", await h2)
    except TimeoutError:
        print("整体超时：子任务已安全取消")


if __name__ == "__main__":
    asyncio.run(main())
```

更多独立可运行示例见 [`examples/`](examples/README_ZH.md)。

---

## 4. 架构原理与开发者指南

每个工作 OS 线程运行独立的 `asyncio` 事件循环，从无锁 `flume` 全局/本地队列拉取任务，底层由已编译 `_multiloop_core` Rust 扩展（运行时必需）中的 64 字节对齐原子计数器与 `parking_lot::Mutex` 状态机提供支撑：

```mermaid
graph TD
    UserApp[用户应用 / 任务流水线] -->|pool.submit| Scheduler[工作窃取调度器]

    subgraph multiloop 核心引擎
        Scheduler -->|全局 / 钉选队列| W1[Worker Loop 线程 1]
        Scheduler -->|全局 / 钉选队列| W2[Worker Loop 线程 2]
        Scheduler -->|全局 / 钉选队列| W3[Worker Loop 线程 3]

        W1 <-->|AtomicMetrics| RustCore[Rust 核心 _multiloop_core]
        W2 <-->|AtomicMetrics| RustCore
        W3 <-->|AtomicMetrics| RustCore
    end

    subgraph 并发原语
        RustCore <--> FastChan[Channel / select_channel]
        RustCore <--> Cancel[RawTaskCancelState / CancelScope]
        RustCore <--> Sync[Lock / RWMutex / Semaphore / WaitGroup]
    end
```

```bash
make develop && make lint && make test
```

---

## 5. 并发契约与相关文档

- **并发语义契约与 UB 边界**：[docs/SEMANTICS_ZH.md](docs/SEMANTICS_ZH.md)（六条全局并发宪法、各原语保证边界、显式不受保护 UB 范围及内部贡献者不变量）。
- **完整 API 参考与原语选型**：[docs/API_ZH.md](docs/API_ZH.md)。
- **纯 Rust 取消栈**：`CancelScope`、`fail_after`/`move_on_after` 与 `TaskGroup` 依托 `RawTaskCancelState` 运行，全程不修改 CPython `task.cancelling()`。
- **项目文档与协议**：[CONTRIBUTING.md](CONTRIBUTING.md) · [CHANGELOG.md](CHANGELOG.md) · [AGENTS.md](AGENTS.md) · [SECURITY.md](SECURITY.md) · [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) · [LICENSE](LICENSE)（MIT）
