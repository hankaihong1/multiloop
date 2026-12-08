# examples/ — 可运行示例

**[English](README.md)**

克隆仓库后（需先通过 `make develop` 编译必需的 `_multiloop_core` Rust 扩展），直接运行：

```bash
uv run python examples/00_pool_basics.py        # 线程池：submit / loop 钉选 / metrics
uv run python examples/01_channels_select.py    # 通道：send/recv / async for / select_channel / 非阻塞
uv run python examples/02_waitgroup_once.py     # 组同步：AsyncWaitGroup / AsyncOnce（含异常缓存）
uv run python examples/03_taskgroup_timeout.py  # 结构化并发：TaskGroup / fail_after / move_on_after / CancelScope
uv run python examples/04_sync_primitives.py    # 同步原语：Lock / Semaphore / Event / Condition / Barrier
uv run python examples/05_multicore_pipeline.py # 多核数据流水线：Channel + AsyncWaitGroup 多生产者多消费者
```

每个脚本均独立完整（`async def main()` + `asyncio.run`），只依赖 `multiloop` 与标准库 `asyncio`，运行即输出结果。

- 原语选型速查与完整签名：[docs/API_ZH.md](../docs/API_ZH.md)
- 并发语义契约、UB 边界与修改前检查清单：[docs/SEMANTICS_ZH.md](../docs/SEMANTICS_ZH.md)
