"""Архивация всех статей будущего выпуска без фильтра отправителя."""

from __future__ import annotations

from ipsas.modules.archive_issue.models import ArchiveResult, IssueArticle
from ipsas.modules.archive_issue.parser import parse_issue_ref
from ipsas.modules.archive_issue.service import process_issue

__all__ = [
    "ArchiveResult",
    "IssueArticle",
    "parse_issue_ref",
    "process_issue",
]
