# AGENTS.md — AI Agent Onboarding Guide for multiloop

> **Repository**: [hankaihong1/multiloop](https://github.com/hankaihong1/multiloop) · **License**: MIT

---

## 1. Project Identity

**multiloop** is a multi-event-loop engine and Go-style concurrency toolkit for Python 3.14t (free-threaded / no-GIL). It wraps a Rust core (`_multiloop_core` via PyO3, flume, and parking_lot) and exposes `EventLoopThreadPool`, `Channel`, `select_channel`, `TaskGroup`, `CancelScope`, `AsyncContext`, `AsyncWaitGroup`, `AsyncOnce`, `AsyncRWMutex`, `Lock`, `Semaphore`, `Condition`, `Barrier`, and `CapacityLimiter`.

Because execution runs across OS threads and isolated event loops with no GIL, correctness requires **formal state-machine invariants, single-mutex conservation laws, OS mutex synchronization (`parking_lot::Mutex` / `threading.Lock`), and out-of-lock `loop.call_soon_threadsafe` wakeups**.

---

## 2. Directory Map

```text
multiloop/
├── src/
│   ├── multiloop/          # Python package (14 modules; __init__.py & __init__.pyi are public facade)
│   │   ├── pool.py         # EventLoopThreadPool multi-loop engine
│   │   ├── primitives.py   # Channel, SendChannel, ReceiveChannel, select_channel, AsyncWaitGroup, AsyncOnce
│   │   ├── context.py      # AsyncContext cascading cancellation tree
│   │   ├── _cancel.py      # CancelScope, fail_after/at, move_on_after/at, sleep, wait_cancellable, checkpoint
│   │   ├── _sync.py        # Lock, Semaphore, Event, Condition, Barrier, CapacityLimiter
│   │   ├── _taskgroup.py   # TaskGroup, TaskHandle, TaskState, TaskStatus
│   │   ├── rwlock.py       # AsyncRWMutex
│   │   └── _rust.py / _metrics.py / _options.py / _logging.py / exceptions.py / testing/
│   ├── lib.rs              # PyO3 module (_multiloop_core)
│   ├── pool.rs             # NativeWorkerPool (flume queues, PollerGuard, SeqCst idle bitmap, drain_all)
│   ├── cancel.rs           # RawTaskCancelState (per-task cancel stack & parked WaiterEntry)
│   ├── waiter.rs           # Monotonic WaiterId (u64) tickets & out-of-lock wake/cancel helpers
│   ├── timeout.rs / errors.rs / metrics.rs
│   ├── channel.rs / sync.rs / waitgroup.rs / rwlock.rs / tests.rs
├── docs/
│   ├── API.md / API_ZH.md             # Primitive quick-pick table + public API reference
│   └── SEMANTICS.md / SEMANTICS_ZH.md # Normative contract, 6 laws, UB boundaries & contributor checklist
├── tests/                  # Pytest suite (including tests/test_docs.py)
├── benchmarks/ & examples/ # Multi-core benchmarks & standalone scripts (README*.md)
├── .github/                # CI/CD workflows, composite actions & scripts (check_release.py, run_rust_tests.py)
├── pyproject.toml / Cargo.toml / Makefile / CONTRIBUTING.md / CHANGELOG.md / CITATION.cff
```

*(Ignore local caches `.ruff_cache/`, `.mypy_cache/`, `.pytest_cache/`, `target/`, etc.)*

---

## 3. Key Conventions & Gates

| Tool / Policy | Configuration / Rule | Gate |
|---|---|---|
| **Python runtime** | `>= 3.14t` (free-threaded only; CI builds `3.14t` & `3.15t`) | `uv` exclusively (no `pip`) |
| **Rust extension** | Compiled `_multiloop_core` required at runtime (no Python fallback; `_try_import_rust_class` defers import-time symbol lookup only for static/AST tooling) | Release LTO (`Cargo.toml`) |
| **mypy / pyright** | `mypy --strict` and `pyright` strict mode | Zero errors |
| **ruff** | Line length 100, `py313` target, `E,F,I,N,UP,W,B,C4,SIM,TCH,RUF` | Zero errors |
| **cargo** | `cargo clippy --locked -- -D warnings`, `cargo fmt --check`, `cargo doc --locked` | Zero warnings |
| **pytest** | `asyncio_mode = "strict"`, Rust tests via `make test-rust` | Zero failures |
| **EN/ZH parity** | `README*.md`, `docs/API*.md`, `docs/SEMANTICS*.md`, `examples/README*.md` must stay structurally identical | Enforced by `tests/test_docs.py` |

- **Request before code, green before merge**: Design changes first for non-trivial changes; never merge failing CI. Docs/examples-only edits (`*.md`, `docs/**`, `examples/**`) run the fast `Docs Drift Check` (`ruff` + `tests/test_docs.py`).
- **GitHub Actions is for CI, not debugging**: Never push debug commits or trigger remote runs for bisecting/troubleshooting.

---

## 4. Concurrency Governance & Architecture Highlights

Before touching any concurrency primitive, **read [`docs/SEMANTICS.md`](docs/SEMANTICS.md)** (especially Laws 1–6, the target component's Section 3 contract + Dimension 8 UB limits, and Section 5 invariants/checklist):

1. **Class A vs B vs C triage**: Never bloat valid state machines with defensive recovery paths for out-of-contract UB (**Class B** — reject fail-fast at entry or document under Dimension 8); resolve contract gaps in `docs/SEMANTICS*.md` first (**Class C**); fix in-contract bugs (**Class A**) only after writing a deterministic minimal reproduction test verified with `--count=50`.
2. **Locks & wakeups**: Registration, fast-path re-check, and wakeup extraction share one mutex; invoke `call_soon_threadsafe(...)`, `coro.close()`, and downstream locks strictly outside locks (`src/waiter.rs`, Law 6). Keep 64-byte alignment on `AtomicMetrics` (`#[repr(align(64))]`) and Dekker `SeqCst` fences on `NativeWorkerPool` idle wakeups.
3. **Seven non-obvious design decisions**:
   - **Anti-barging FIFO in `Channel`** (`src/channel.rs`): `try_send`/`try_recv` reject overtaking queued waiters; `in_flight_putters` / `in_flight_getters` forward reservations on cancellation or closed target loop.
   - **Pure Rust cancel stack (`CancelScope`)** (`_cancel.py`, `src/cancel.rs`): Never mutates CPython `task.cancel()`/`uncancel()`/`cancelling()`; `shield=True` blocks outer scopes; `__aexit__` distinguishes `PLAIN`, `MOVE_ON`, and `FAIL_AFTER` while preserving external `task.cancel()`. `submit_many(..., cancel_scope=...)` accepts `len(targets) <= 1` only.
   - **`Condition` lock-free `notify()` & re-acquire forwarding** (`_sync.py`, `src/sync.rs`): Registers `WaiterId` before releasing `Lock`; `notify()` skips holding `Lock`; cancellation during `_reacquire_lock` runs a shielding retry loop and forwards notification via `forward_notify()`.
   - **`Barrier` generation auto-break** (`src/sync.rs`): Monotonic `generation` + `WaiterId` breaks only the active round on pre-trip cancellation without poisoning subsequent `reset()` rounds.
   - **Work-stealing `PollerGuard` gate** (`src/pool.rs`): Momentary `num_polling < max(num_workers/2, 1)` gate bounds global-queue contention; RAII `PollerGuard` prevents leaks on unwind.
   - **4-tier `pop_work` & unbounded `pin_to` channels** (`src/pool.rs`): Consumes private buffer -> global batch -> local pinned queue -> sibling buffer stealing; drains all sources on shutdown.
   - **Bounded `Semaphore` Option & explicit ownership** (`_sync.py`, `src/sync.rs`, `_taskgroup.py`): Single-mutex `0 <= borrowed <= max_value` prevents over-release (`ValueError`); `Lock` and `AsyncRWMutex` forbid dead-owner reaping; `TaskGroup`/`TaskHandle` bind physically to host loop (**T3**) and wait on worker-side drain completion in `pool=` mode.

---

## 5. Quick Commands

All commands assume `make sync` (`uv sync --locked --group dev`). *(In offline/sandboxed environments, build the extension via `uv run --no-sync maturin develop --release --locked --skip-install --offline`.)*

```bash
make develop                                          # Build & install release Rust extension
make format                                           # Format Python (ruff) and Rust (rustfmt)
make lint                                             # check-release + ruff + mypy + pyright + cargo clippy/fmt/doc
make test-docs                                        # Docs EN/ZH parity, symbol coverage, & AST checks
make test-rust                                        # Rust unit tests (src/tests.rs)
make test                                             # make test-rust + full pytest suite
uv run --no-sync pytest tests/<file>.py --count=50    # Stress-test a single target file (never whole suite)
make bench                                            # Run benchmarks
make all                                              # develop + lint + test
```
