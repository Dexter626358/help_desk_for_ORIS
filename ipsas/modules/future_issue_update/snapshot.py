"""Снимки состояния — no-op в IPSAS (сессия хранит job на диске)."""

from __future__ import annotations

from pathlib import Path
from typing import Any


def save_snapshot(*_args: Any, **_kwargs: Any) -> Path:
    """Совместимость с референсом: снимок не пишется отдельно."""
    return Path("")
