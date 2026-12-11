"""The operator console is plain static files: check they exist, stay self-contained, and parse."""

from __future__ import annotations

import re
import shutil
import subprocess
from html.parser import HTMLParser
from pathlib import Path

import pytest

from relay.console import STATIC_DIR

ASSETS = ("index.html", "app.js", "lib.js", "styles.css")
SCRIPTS = ("lib.js", "app.js")
NODE_TEST = Path(__file__).parent / "lib.test.cjs"
EXTERNAL = re.compile(r"""(?:https?:)?//[A-Za-z0-9.-]+\.[A-Za-z]{2,}""")


class _References(HTMLParser):
    """Collects every attribute that makes the browser fetch or navigate to a URL."""

    URL_ATTRS = frozenset({"src", "href", "action", "poster", "data", "srcset", "formaction"})

    def __init__(self) -> None:
        super().__init__()
        self.refs: list[tuple[str, str, str]] = []
        self.inline_scripts = 0
        self.inline_styles = 0
        self.csp: str | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        values = {k: v for k, v in attrs if v is not None}
        if tag == "script" and "src" not in values:
            self.inline_scripts += 1
        if tag == "meta" and values.get("http-equiv", "").lower() == "content-security-policy":
            self.csp = values.get("content")
        if "style" in values:
            self.inline_styles += 1
        for name, value in values.items():
            if name in self.URL_ATTRS:
                self.refs.append((tag, name, value))

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        self.handle_starttag(tag, attrs)


def _parse_index() -> _References:
    parser = _References()
    parser.feed((STATIC_DIR / "index.html").read_text(encoding="utf-8"))
    return parser


@pytest.mark.parametrize("name", ASSETS)
def test_asset_exists_and_is_not_empty(name: str) -> None:
    path = STATIC_DIR / name
    assert path.is_file(), f"{name} is missing from {STATIC_DIR.name}"
    assert path.stat().st_size > 200


def test_index_references_only_relative_paths() -> None:
    refs = _parse_index().refs
    assert refs, "index.html references nothing"
    for tag, attr, value in refs:
        assert not value.startswith(("/", "//")), f"<{tag} {attr}={value!r}> is not relative"
        assert not re.match(r"^[A-Za-z][A-Za-z0-9+.-]*:", value), (
            f"<{tag} {attr}={value!r}> has a scheme"
        )
        if not value.startswith("#"):
            assert (STATIC_DIR / value).is_file(), f"<{tag} {attr}={value!r}> does not resolve"


def test_index_loads_the_expected_files_in_order() -> None:
    sources = [
        value
        for tag, attr, value in _parse_index().refs
        if (tag, attr) in {("script", "src"), ("link", "href")}
    ]
    assert sources == ["styles.css", "lib.js", "app.js"]


def test_index_has_no_inline_code_and_a_restrictive_csp() -> None:
    parsed = _parse_index()
    assert parsed.inline_scripts == 0
    assert parsed.inline_styles == 0
    assert parsed.csp is not None
    directives = {d.split()[0]: d.split()[1:] for d in parsed.csp.split(";") if d.strip()}
    assert directives["script-src"] == ["'self'"]
    assert directives["object-src"] == ["'none'"]
    assert directives["base-uri"] == ["'none'"]
    assert "'unsafe-inline'" not in parsed.csp
    assert "'unsafe-eval'" not in parsed.csp


@pytest.mark.parametrize("name", ASSETS)
def test_no_external_urls_in_assets(name: str) -> None:
    text = (STATIC_DIR / name).read_text(encoding="utf-8")
    found = [m.group(0) for m in EXTERNAL.finditer(text)]
    # Literal example hosts in comments and the SVG/XML namespace are not fetches.
    allowed = ("example.test", "example.com", "www.w3.org")
    offenders = [u for u in found if not any(a in u for a in allowed)]
    assert not offenders, f"{name} mentions external hosts: {offenders}"


def test_no_framework_or_build_artifacts_in_static_dir() -> None:
    names = {p.name for p in STATIC_DIR.rglob("*") if p.is_file()}
    assert names == set(ASSETS)


def test_app_never_persists_tokens_in_web_storage() -> None:
    js = (STATIC_DIR / "app.js").read_text(encoding="utf-8")
    for stmt in re.findall(r"(?:sessionStorage|localStorage)\.setItem\([^)]*\)", js):
        assert not re.search(r"access_token|refresh_token|id_token|token\b", stmt), stmt
    assert "localStorage" not in js


def test_commands_send_idempotency_keys() -> None:
    js = (STATIC_DIR / "app.js").read_text(encoding="utf-8")
    assert "Idempotency-Key" in js
    for command in ("approval", "emergency-ack", "cancel", "reschedule", "assign-vendor"):
        assert f"'{command}'" in js or f'"{command}"' in js


@pytest.mark.parametrize("name", SCRIPTS)
def test_script_passes_node_syntax_check(name: str) -> None:
    node = shutil.which("node")
    if node is None:
        pytest.skip("node is not installed; JavaScript syntax cannot be checked")
    result = subprocess.run(
        [node, "--check", str(STATIC_DIR / name)],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_library_unit_tests_pass_under_node() -> None:
    node = shutil.which("node")
    if node is None:
        pytest.skip("node is not installed; the console library tests need it")
    result = subprocess.run(
        [node, "--test", str(NODE_TEST)], capture_output=True, text=True, timeout=90, check=False
    )
    assert result.returncode == 0, result.stdout[-4000:] + result.stderr[-2000:]
