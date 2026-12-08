"""Documentation consistency tests: public API coverage + doc code-block syntax.

Two responsibilities:

1. Every public symbol in ``multiloop.__all__`` must have a ``### `X``` entry in
   docs/API.md — prevents "new API without docs" drift.
2. All python code blocks in README / docs / examples must pass ``ast.parse``
   — prevents stale example syntax.  Syntax-level check only, no execution
   (timing-sensitive examples would be flaky).
"""

from __future__ import annotations

import ast
import pathlib
import re

ROOT = pathlib.Path(__file__).resolve().parent.parent

# API.md entry headings look like: ### `Channel` (the Quick Examples
# section uses a "### 1. `X`" prefix)
_API_SYMBOL_RE = re.compile(r"^###\s+(?:\d+\.\s+)?`([A-Za-z_]\w*)`", re.MULTILINE)
_SEMANTICS_HEADING_RE = re.compile(r"^###\s+3\.\d+\s+(.+)$")
_BACKTICK_IDENT_RE = re.compile(r"`([A-Za-z_]\w*)`")

# Non-concurrency utilities and exceptions exported by multiloop.__all__
_NON_CONCURRENCY_SYMBOLS = frozenset(
    {
        "__version__",
        "get_logger",
        "set_log_level",
        "MultiloopError",
        "ChannelClosedError",
        "ThreadPoolClosedError",
        "TimeoutError",
        "WouldBlock",
    }
)


def _extract_api_symbols(path: pathlib.Path) -> set[str]:
    """Extract documented symbol names of the form ``### `Name``` from markdown."""
    return set(_API_SYMBOL_RE.findall(path.read_text(encoding="utf-8")))


def _extract_python_blocks(path: pathlib.Path) -> list[str]:
    """Extract all ```python fenced code blocks from markdown."""
    text = path.read_text(encoding="utf-8")
    return re.findall(r"```python\n(.*?)```", text, re.DOTALL)


def test_all_public_symbols_documented() -> None:
    """Every symbol in __all__ must have a docs/API.md entry (__version__ is
    exempt — it is a build constant, not an API symbol)."""
    import multiloop

    documented = _extract_api_symbols(ROOT / "docs" / "API.md")
    missing = sorted(set(multiloop.__all__) - documented - {"__version__"})
    assert not missing, f"docs/API.md is missing documentation entries for: {missing}"


def test_doc_code_blocks_parse() -> None:
    """All python code blocks in README / docs must be syntactically valid."""
    for name in (
        "README.md",
        "README_ZH.md",
        "docs/API.md",
        "docs/API_ZH.md",
        "docs/SEMANTICS.md",
        "docs/SEMANTICS_ZH.md",
    ):
        path = ROOT / name
        for i, block in enumerate(_extract_python_blocks(path)):
            try:
                ast.parse(block)
            except SyntaxError as exc:
                raise AssertionError(
                    f"{name} code block #{i + 1} has a syntax error: {exc}"
                ) from exc


def test_examples_parse() -> None:
    """examples/*.py must be syntactically valid (same anti-drift check level as docs)."""
    examples = sorted((ROOT / "examples").glob("*.py"))
    assert examples, "no .py files under examples/"
    for path in examples:
        try:
            ast.parse(path.read_text(encoding="utf-8"))
        except SyntaxError as exc:
            raise AssertionError(f"{path.name} has a syntax error: {exc}") from exc


# ---------------------------------------------------------------------------
# EN/ZH mirror consistency
# ---------------------------------------------------------------------------

# (English file, Chinese mirror) pairs; structure must be identical (translation
# changes only the language, never the structure)
_MIRROR_PAIRS = [
    ("README.md", "README_ZH.md"),
    ("docs/API.md", "docs/API_ZH.md"),
    ("docs/SEMANTICS.md", "docs/SEMANTICS_ZH.md"),
    ("examples/README.md", "examples/README_ZH.md"),
]


def _count_headings(path: pathlib.Path, level: int) -> list[str]:
    """Extract heading texts of the given level ('#' count).  Matching the rule
    with a trailing space (e.g. ``## ``) avoids `###` being mis-matched by a
    lower-level rule."""
    prefix = "#" * level
    return [
        line.strip()[len(prefix) :].strip()
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip().startswith(prefix + " ")
    ]


def test_api_mirror_symbols_match() -> None:
    """The ### `X` symbol sets of API.md and API_ZH.md must be identical (symbols are not translated)."""
    en = _extract_api_symbols(ROOT / "docs" / "API.md")
    zh = _extract_api_symbols(ROOT / "docs" / "API_ZH.md")
    assert en == zh, (
        f"API mirror symbol sets differ: only-EN={sorted(en - zh)}, only-ZH={sorted(zh - en)}"
    )


def test_doc_mirror_headings_count_match() -> None:
    """Each mirror pair must have the same # / ## / ### heading count (guards against
    forgetting the mirror when adding/removing sections)."""
    for en_name, zh_name in _MIRROR_PAIRS:
        en_path, zh_path = ROOT / en_name, ROOT / zh_name
        for level in (1, 2, 3):
            en_n = len(_count_headings(en_path, level))
            zh_n = len(_count_headings(zh_path, level))
            assert en_n == zh_n, (
                f"{en_name} vs {zh_name}: {'#' * level} heading count differs: EN={en_n}, ZH={zh_n}"
            )


def _extract_semantics_sections(path: pathlib.Path) -> list[tuple[list[str], str]]:
    """Extract ``(symbols, body)`` pairs for each ``### 3.X ...`` component section."""
    sections: list[tuple[list[str], str]] = []
    current_symbols: list[str] | None = None
    current_body: list[str] = []

    for line in path.read_text(encoding="utf-8").splitlines():
        match = _SEMANTICS_HEADING_RE.match(line)
        if match is not None:
            if current_symbols is not None:
                sections.append((current_symbols, "\n".join(current_body)))
            current_symbols = _BACKTICK_IDENT_RE.findall(match.group(1))
            current_body = []
        elif current_symbols is not None:
            if line.startswith(("## ", "### ")):
                sections.append((current_symbols, "\n".join(current_body)))
                current_symbols = None
                current_body = []
            else:
                current_body.append(line)

    if current_symbols is not None:
        sections.append((current_symbols, "\n".join(current_body)))
    return sections


def test_semantics_covers_all_concurrency_symbols() -> None:
    """Every concurrency symbol in __all__ must be uniquely covered in EN and ZH semantics docs."""
    import multiloop

    expected = set(multiloop.__all__) - _NON_CONCURRENCY_SYMBOLS
    extracted_by_lang: dict[str, set[str]] = {}

    for label, rel_path in (("EN", "docs/SEMANTICS.md"), ("ZH", "docs/SEMANTICS_ZH.md")):
        sections = _extract_semantics_sections(ROOT / rel_path)
        assert sections, f"{rel_path} contains no ### 3.X component sections"

        seen: set[str] = set()
        duplicates: list[str] = []
        for symbols, _body in sections:
            for sym in symbols:
                if sym in seen:
                    duplicates.append(sym)
                seen.add(sym)

        assert not duplicates, f"{rel_path} has duplicate concurrency symbols: {duplicates}"
        missing = sorted(expected - seen)
        extra = sorted(seen - expected)
        assert not missing and not extra, (
            f"{rel_path} concurrency symbol mismatch: missing={missing}, extra={extra}"
        )
        extracted_by_lang[label] = seen

    assert extracted_by_lang["EN"] == extracted_by_lang["ZH"]


def test_semantics_sections_have_eight_dimensions() -> None:
    """Every ### 3.X component section in SEMANTICS.md and SEMANTICS_ZH.md must contain
    all eight contract dimensions (1 through 8), including Explicit Non-Guarantees."""
    for rel_path in ("docs/SEMANTICS.md", "docs/SEMANTICS_ZH.md"):
        sections = _extract_semantics_sections(ROOT / rel_path)
        assert sections, f"{rel_path} contains no ### 3.X component sections"
        for symbols, body in sections:
            for dim in range(1, 9):
                assert re.search(rf"(?m)^{dim}\.\s+\*\*", body) is not None, (
                    f"{rel_path} section {symbols} is missing dimension {dim}"
                )
