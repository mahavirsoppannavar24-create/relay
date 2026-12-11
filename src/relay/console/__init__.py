"""Operator console: static single-page UI served by the API process at ``/console``."""

from pathlib import Path

STATIC_DIR = Path(__file__).parent / "static"
"""Directory of the console's static assets (``index.html`` and its scripts/styles)."""
