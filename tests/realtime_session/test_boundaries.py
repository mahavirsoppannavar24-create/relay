"""The voice engine depends only on contracts: no storage, conversations, workflows,
integrations or app code."""

from __future__ import annotations

import ast
from pathlib import Path

import relay.realtime.session

FORBIDDEN = (
    "relay.storage",
    "relay.conversations",
    "relay.workflows",
    "relay.integrations",
    "relay.app",
)


def _imported_modules(path: Path) -> set[str]:
    modules: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None and node.level == 0:
            modules.add(node.module)
    return modules


def test_engine_imports_nothing_from_product_layers() -> None:
    package = Path(relay.realtime.session.__file__).parent
    sources = sorted(package.glob("*.py"))
    assert len(sources) > 5
    offending = {
        f"{path.name}: {module}"
        for path in sources
        for module in _imported_modules(path)
        if any(module == f or module.startswith(f + ".") for f in FORBIDDEN)
    }
    assert offending == set()
