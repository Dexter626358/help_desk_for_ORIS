"""Аудит-заглушка: события логируются через стандартный logger при необходимости."""

from __future__ import annotations

from typing import Any

from ipsas.utils.logger import get_logger

logger = get_logger(__name__)


def append_audit(
    *,
    event: str,
    object_url: str = "",
    object_id: str = "",
    result: str = "",
    error: str = "",
    fields: Any = None,
    old: Any = None,
    new: Any = None,
    extra: dict[str, Any] | None = None,
) -> None:
    """Совместимость с референсом; пишет debug-лог вместо jsonl."""
    logger.debug(
        "future_issue_update audit event=%s id=%s result=%s error=%s extra=%s",
        event,
        object_id or object_url,
        result,
        error,
        extra or {},
    )
