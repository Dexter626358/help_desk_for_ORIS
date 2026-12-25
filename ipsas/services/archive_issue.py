"""Оркестрация: ссылка на будущий выпуск → архивация всех статей."""

from __future__ import annotations

from collections import Counter
from typing import Any
from urllib.parse import urlparse

from ipsas.common.ssrf import assert_safe_fetch_url
from ipsas.config.settings import get_settings
from ipsas.modules.archive_issue.parser import issue_toc_url, parse_issue_ref
from ipsas.modules.archive_issue.service import process_issue
from ipsas.modules.eng_metadata.platform_auth import (
    PlatformAuthError,
    ensure_platform_auth,
)
from ipsas.utils.logger import get_logger

logger = get_logger(__name__)


def validate_issue_url(issue_url: str) -> str:
    url = (issue_url or "").strip()
    if not url:
        raise ValueError("Укажите ссылку на будущий выпуск (issueToc)")
    if "://" not in url:
        url = "https://" + url
    parsed = urlparse(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("Ссылка на выпуск должна быть абсолютным http(s) URL")
    assert_safe_fetch_url(url, resolve_dns=True)
    return url


def execute(
    *,
    issue_url: str,
    dry_run: bool = True,
    verify: bool = True,
) -> dict[str, Any]:
    """
    Заархивировать все статьи будущего выпуска.

    Returns:
        summary с journal, issue_id, dry_run, counts и списком results.
    """
    url = (issue_url or "").strip()
    if not url:
        raise ValueError("Укажите ссылку на будущий выпуск (issueToc)")
    base_url, journal, issue_id = parse_issue_ref(url)

    settings = get_settings()
    if not settings.platform_username or not settings.platform_password:
        raise ValueError(
            "Задайте PLATFORM_USERNAME / PLATFORM_PASSWORD "
            "(или RCSI_USERNAME / RCSI_PASSWORD) в .env"
        )

    url = validate_issue_url(url)
    toc_url = issue_toc_url(base_url, journal, issue_id)
    assert_safe_fetch_url(toc_url, resolve_dns=True)

    auth = ensure_platform_auth(
        username=settings.platform_username,
        password=settings.platform_password,
        base_url=base_url,
        cookie_file=settings.platform_cookie_file,
        timeout=float(settings.request_timeout),
        ssl_verify=bool(settings.platform_ssl_verify),
    )

    try:
        results = process_issue(
            auth,
            journal,
            issue_id,
            delay=float(settings.platform_request_delay),
            dry_run=dry_run,
            verify=verify and not dry_run,
        )
    except PlatformAuthError as exc:
        raise ValueError(f"Ошибка доступа к платформе: {exc}") from exc

    counts = Counter(r.status for r in results)
    summary = {
        "journal": journal,
        "issue_id": issue_id,
        "issue_url": url,
        "toc_url": toc_url,
        "dry_run": dry_run,
        "total": len(results),
        "counts": dict(counts),
        "archived": counts.get("archived", 0),
        "dry_run_hits": counts.get("dry_run", 0),
        "errors": counts.get("error", 0) + counts.get("verify_failed", 0),
        "results": [r.to_dict() for r in results],
    }
    logger.info(
        "archive_issue journal=%s issue=%s dry_run=%s total=%s archived=%s errors=%s",
        journal,
        issue_id,
        dry_run,
        summary["total"],
        summary["archived"],
        summary["errors"],
    )
    return summary
