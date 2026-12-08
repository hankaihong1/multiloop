# Contributing to multiloop

Thank you for contributing! Please read and follow our [Code of Conduct](CODE_OF_CONDUCT.md).

---

## Development Setup & Build

`multiloop` targets **Python `>= 3.14t`** (free-threaded / no-GIL), uses **`uv`** exclusively (never `pip`), and requires a **stable Rust toolchain** (`clippy`, `rustfmt`) to build the `_multiloop_core` extension (`PyO3` + `flume` + `parking_lot`).

```bash
make sync             # uv sync --locked --group dev
make develop          # uv run maturin develop --release --locked (required before importing multiloop)
```

> Release mode (`opt-level = 3`, thin LTO in `Cargo.toml`) is required for accurate benchmark performance.

---

## Testing, Stress Checks & Linting

```bash
make test             # Rust unit tests (src/tests.rs) + pytest suite
make test-rust        # Rust unit tests only (.github/scripts/run_rust_tests.py)
make test-docs        # Docs EN/ZH mirror parity, API/SEMANTICS symbol coverage & AST checks
make bench            # Multi-core performance benchmarks

make format           # ruff format + cargo fmt
make lint             # check-release + ruff (check/format) + mypy --strict + pyright + cargo clippy/fmt/doc
make all              # Full pre-submission gate: develop + lint + test
```

- **Targeted race debugging**: Run `uv run --no-sync pytest tests/<file>.py -p no:cacheprovider --count=50` on the specific target file or test (avoid repeating the entire suite).
- **Mandatory bug-fix flow**: Write a minimal deterministic reproduction test (`--count=50` failing reliably) **before** fixing; keep it as a regression test.
- **Touching concurrency code**: Read [docs/SEMANTICS.md](docs/SEMANTICS.md) (Sections 1–5: global laws, component contracts, explicit UB rules, invariants, and pre-change checklist) first. Looking for the right primitive or examples? Check [docs/API.md](docs/API.md) and [`examples/`](examples/README.md).

---

## Documentation (EN/ZH Mirrors)

Every user-facing doc maintains an English original and a Chinese mirror:

- `README.md` ↔ `README_ZH.md`
- `docs/API.md` ↔ `docs/API_ZH.md`
- `docs/SEMANTICS.md` ↔ `docs/SEMANTICS_ZH.md`
- `examples/README.md` ↔ `examples/README_ZH.md`

Edit both files in the same PR with identical structure (`#`/`##`/`###` headings and valid code blocks); `make test-docs` enforces parity.

---

## PR & Release Process

- **Target branch**: Open focused PRs against `main`.
- **Request before code**: File an issue/proposal before non-trivial design changes.
- **Green before merge**: All required checks must pass (`Lint & Static Analysis`, `Docs Drift Check`, and OS-grouped `Build & Test` for free-threaded `3.14t` and `3.15t` on Linux, macOS, and Windows).
  - Docs/examples-only PRs (`*.md`, `docs/**`, `examples/**`) run the lightweight `Docs Drift Check` (`ruff` on `tests/test_docs.py` & `examples` + `make test-docs`).
- **PR labels & publishing**: Label PRs (`feature` / `fix` / `docs` / `chore` / `breaking`) for Release Drafter (`release-drafter.yml`). Releases build & verify `cp314t` / `cp315t` wheels and `sdist` via `.github/workflows/publish.yml` using Trusted Publishing (OIDC).

---

## License

Contributions are licensed under the [MIT License](LICENSE).
