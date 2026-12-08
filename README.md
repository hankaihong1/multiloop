# multiloop: Multi-Event-Loop Engine & Concurrency Toolkit for Python 3.14t

[![CI](https://img.shields.io/github/actions/workflow/status/hankaihong1/multiloop/ci.yml)](https://github.com/hankaihong1/multiloop/actions/workflows/ci.yml)
[![Python 3.14t](https://img.shields.io/badge/Python-3.14t%20Free--Threaded-blue.svg)](https://www.python.org/)
[![Rust Core](https://img.shields.io/badge/Rust-Core-orange.svg)](https://www.rust-lang.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

> **Multi-event-loop concurrency engine and Go-style concurrency toolkit for Python 3.14t (Free-Threaded / No-GIL), backed by Rust (`PyO3` + `flume` + `parking_lot`).**

**[中文版 (Chinese)](README_ZH.md)**

---

## Table of Contents

- [1. Installation](#1-installation)
- [2. Multi-Core Performance & Benchmarks](#2-multi-core-performance--benchmarks)
- [3. Python API Usage](#3-python-api-usage)
- [4. Architecture & Developer Guide](#4-architecture--developer-guide)
- [5. Concurrency Contract & Resources](#5-concurrency-contract--resources)

---

## 1. Installation

Requires **Python `>= 3.14t`** (free-threaded / no-GIL), **`uv`**, and a **stable Rust toolchain** ([rustup](https://rustup.rs)) to compile `_multiloop_core`.

```bash
uv add multiloop
git clone https://github.com/hankaihong1/multiloop.git && cd multiloop
make sync && make develop
```

---

## 2. Multi-Core Performance & Benchmarks

`multiloop` scales across physical CPU cores via isolated per-thread event loops without GIL contention.

*Apple M1 (8 cores, 8GB RAM, Python 3.14.6 Free-Threaded No-GIL, release build):*

| Workload (Benchmark Scenario) | 1 Worker Loop | 4 Worker Loops | 8 Worker Loops | Max Speedup |
|---|---|---|---|---|
| **CPU-bound Dispatch (40 × 2M ops)** | 2.88 s | 0.79 s | **0.60 s** | **4.83x** |
| **Cross-Thread Channel Ping-Pong (100k)** | 185k msgs/s | 340k msgs/s | **410k msgs/s** | **2.21x** |

```bash
uv run python benchmarks/bench_multithread_loops.py
uv run python benchmarks/benchmark_pull_model.py
```

---

## 3. Python API Usage

### 1. Multi-Core Thread Pool

```python
import asyncio
import multiloop


async def heavy_task(x: int) -> int:
    await asyncio.sleep(0.01)
    return x * 2


async def main() -> None:
    async with multiloop.EventLoopThreadPool(num_threads=4) as pool:
        fut = pool.submit(heavy_task, 42)
        print(f"Computed result: {await fut}")


if __name__ == "__main__":
    asyncio.run(main())
```

### 2. Go-Style Channels & select_channel

```python
import asyncio
import multiloop


async def main() -> None:
    ch1 = multiloop.Channel(maxsize=10)
    ch2 = multiloop.Channel(maxsize=10)

    async def producer() -> None:
        await ch1.send("Message from Worker A")

    asyncio.create_task(producer())

    selected_ch, val = await multiloop.select_channel(ch1, ch2)
    print(f"Received: {val}")


if __name__ == "__main__":
    asyncio.run(main())
```

### 3. Group Synchronization with AsyncWaitGroup

```python
import asyncio
import multiloop


async def worker(name: str, wg: multiloop.AsyncWaitGroup) -> None:
    await asyncio.sleep(0.02)
    print(f"worker {name} done")


async def main() -> None:
    wg = multiloop.AsyncWaitGroup()

    async with multiloop.EventLoopThreadPool(num_threads=4) as pool:
        for i in range(5):
            pool.submit(wg.track(worker(f"task-{i}", wg)))
        await wg.wait()


if __name__ == "__main__":
    asyncio.run(main())
```

### 4. Structured Concurrency with TaskGroup & Timeouts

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
        print("Timed out: child tasks cancelled safely")


if __name__ == "__main__":
    asyncio.run(main())
```

More runnable scripts: [`examples/`](examples/README.md).

---

## 4. Architecture & Developer Guide

Each worker OS thread runs an isolated `asyncio` event loop dispatching from lock-free `flume` global/local queues, backed by 64-byte padded atomic metrics and `parking_lot::Mutex` state machines in the compiled `_multiloop_core` Rust extension (required at runtime):

```mermaid
graph TD
    UserApp[User Application / Task Pipeline] -->|pool.submit| Scheduler[Work-Stealing Scheduler]

    subgraph multiloop Core Engine
        Scheduler -->|Global / Pinned Queue| W1[Worker Loop Thread 1]
        Scheduler -->|Global / Pinned Queue| W2[Worker Loop Thread 2]
        Scheduler -->|Global / Pinned Queue| W3[Worker Loop Thread 3]

        W1 <-->|AtomicMetrics| RustCore[Rust Core _multiloop_core]
        W2 <-->|AtomicMetrics| RustCore
        W3 <-->|AtomicMetrics| RustCore
    end

    subgraph Concurrency Primitives
        RustCore <--> FastChan[Channel / select_channel]
        RustCore <--> Cancel[RawTaskCancelState / CancelScope]
        RustCore <--> Sync[Lock / RWMutex / Semaphore / WaitGroup]
    end
```

```bash
make develop && make lint && make test
```

---

## 5. Concurrency Contract & Resources

- **Normative Semantics Contract & UB Boundaries**: [docs/SEMANTICS.md](docs/SEMANTICS.md) (6 Global Concurrency Laws, per-primitive guarantees, explicit out-of-contract UB limits, and internal contributor invariants).
- **API Reference & Primitive Selection**: [docs/API.md](docs/API.md).
- **Pure Rust Cancel Stack**: `CancelScope`, `fail_after`/`move_on_after`, and `TaskGroup` operate via `RawTaskCancelState` without mutating CPython `task.cancelling()`.
- **Project Links**: [CONTRIBUTING.md](CONTRIBUTING.md) · [CHANGELOG.md](CHANGELOG.md) · [AGENTS.md](AGENTS.md) · [SECURITY.md](SECURITY.md) · [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) · [LICENSE](LICENSE) (MIT)
