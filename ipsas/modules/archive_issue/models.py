"""Модели архивации статей будущего выпуска."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


@dataclass
class IssueArticle:
    article_id: int
    title: str
    authors: str = ""
    section: str = ""
    pages: str = ""
    url: str = ""


@dataclass
class ArchiveResult:
    journal: str
    issue_id: int
    article_id: int
    title: str
    sender: str
    status: str
    message: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
