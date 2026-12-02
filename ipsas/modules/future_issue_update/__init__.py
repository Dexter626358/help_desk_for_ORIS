"""Обновление метаданных будущего выпуска из ZIP (XML + PDF)."""

from __future__ import annotations

__all__ = [
    "analyze",
    "build_rows",
    "load_config",
]

from ipsas.modules.future_issue_update.config import load_config
from ipsas.modules.future_issue_update.pipeline import analyze
from ipsas.modules.future_issue_update.present import build_rows
