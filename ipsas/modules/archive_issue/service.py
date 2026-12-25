"""Архивация всех статей будущего выпуска без фильтра отправителя."""

from __future__ import annotations

import logging
import time
from typing import Protocol

from ipsas.modules.archive_by_sender.parser import (
    build_skip_payload,
    extract_sender,
    is_login_page,
    parse_email_form,
    submission_url,
    unsuitable_url,
)
from ipsas.modules.archive_issue.models import ArchiveResult, IssueArticle
from ipsas.modules.archive_issue.parser import (
    article_in_toc,
    issue_toc_url,
    looks_like_issue_toc,
    parse_issue_toc,
)
from ipsas.modules.eng_metadata.platform_auth import PlatformAuthError

logger = logging.getLogger(__name__)


class PlatformHttpClient(Protocol):
    """Минимальный HTTP-клиент платформы (PlatformAuthClient)."""

    base_url: str

    def get_text(self, url: str, encoding: str = "utf-8") -> str: ...

    def request(
        self,
        url: str,
        *,
        data: dict[str, str] | None = None,
        method: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, str, bytes]: ...


def fetch_issue_articles(
    auth: PlatformHttpClient,
    journal: str,
    issue_id: int,
) -> tuple[str, list[IssueArticle]]:
    """Загрузить issueToc и вернуть (html, статьи)."""
    toc_url = issue_toc_url(auth.base_url, journal, issue_id)
    html = auth.get_text(toc_url)
    if is_login_page(html):
        raise PlatformAuthError(f"Нет доступа к {toc_url}")
    articles = parse_issue_toc(html, base_url=auth.base_url, journal=journal)
    if not articles:
        logger.info("В содержании выпуска нет статей: %s", toc_url)
        if html and not looks_like_issue_toc(html):
            logger.warning(
                "HTML содержания не похож на issueToc, статей не найдено: %s",
                toc_url,
            )
    return html, articles


def archive_article(
    auth: PlatformHttpClient,
    journal: str,
    issue_id: int,
    article: IssueArticle,
    *,
    dry_run: bool = True,
) -> ArchiveResult:
    """Отклонить и заархивировать статью без письма, независимо от отправителя."""
    base = auth.base_url.rstrip("/")
    result = ArchiveResult(
        journal=journal,
        issue_id=issue_id,
        article_id=article.article_id,
        title=article.title,
        sender="",
        status="pending",
        message="",
    )

    detail_url = article.url or submission_url(base, journal, article.article_id)
    if detail_url.startswith("/"):
        detail_url = f"{base}{detail_url}"
    try:
        detail_html = auth.get_text(detail_url)
        if is_login_page(detail_html):
            raise PlatformAuthError(f"Нет доступа к {detail_url}")
        result.sender = extract_sender(detail_html)
    except PlatformAuthError:
        raise
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "Не удалось прочитать отправителя id=%s: %s",
            article.article_id,
            exc,
        )

    reject_url = unsuitable_url(base, journal, article.article_id)
    reject_html = auth.get_text(reject_url)
    if is_login_page(reject_html):
        raise PlatformAuthError(f"Нет доступа к {reject_url}")

    form = parse_email_form(reject_html)
    payload = build_skip_payload(form)
    action = form.form_action
    if action.startswith("/"):
        action = f"{base}{action}"

    if dry_run:
        result.status = "dry_run"
        result.message = (
            f"будет отклонена без письма через {action} "
            f"({form.skip_field}={form.skip_value!r})"
        )
        return result

    status, final_url, content = auth.request(
        action,
        data=payload,
        headers={"Referer": reject_url, "Origin": base},
    )
    body = content.decode("utf-8", "replace")
    if status >= 400:
        result.status = "error"
        result.message = f"HTTP {status}"
        return result
    if is_login_page(body):
        result.status = "error"
        result.message = "после POST снова страница логина"
        return result

    result.status = "archived"
    result.message = f"отклонена и заархивирована без письма ({final_url})"
    return result


def verify_removed_from_toc(
    auth: PlatformHttpClient,
    journal: str,
    issue_id: int,
    results: list[ArchiveResult],
) -> None:
    """Пометить verify_failed, если статья всё ещё в содержании выпуска."""
    toc_url = issue_toc_url(auth.base_url, journal, issue_id)
    toc_html = auth.get_text(toc_url)
    if is_login_page(toc_html):
        raise PlatformAuthError(f"Нет доступа к {toc_url}")
    for result in results:
        if result.status != "archived":
            continue
        if article_in_toc(toc_html, result.article_id):
            result.status = "verify_failed"
            result.message = "POST выполнен, но статья всё ещё в содержании выпуска"


def process_issue(
    auth: PlatformHttpClient,
    journal: str,
    issue_id: int,
    *,
    delay: float = 0.35,
    dry_run: bool = True,
    verify: bool = True,
) -> list[ArchiveResult]:
    """Заархивировать все статьи содержания выпуска."""
    _html, articles = fetch_issue_articles(auth, journal, issue_id)
    logger.info(
        "Выпуск %s/%s: статей в содержании %s",
        journal,
        issue_id,
        len(articles),
    )
    if not articles:
        return []

    results: list[ArchiveResult] = []
    for idx, article in enumerate(articles, start=1):
        logger.info(
            "[%s/%s] %s issue=%s id=%s | %s",
            idx,
            len(articles),
            journal,
            issue_id,
            article.article_id,
            article.title[:80],
        )
        try:
            result = archive_article(
                auth,
                journal,
                issue_id,
                article,
                dry_run=dry_run,
            )
        except Exception as exc:  # noqa: BLE001
            result = ArchiveResult(
                journal=journal,
                issue_id=issue_id,
                article_id=article.article_id,
                title=article.title,
                sender="",
                status="error",
                message=str(exc),
            )
            logger.error("Ошибка архивации id=%s: %s", article.article_id, exc)
        results.append(result)
        logger.info(
            "  -> %s | sender=%r | %s",
            result.status,
            result.sender,
            result.message,
        )
        if delay > 0:
            time.sleep(delay)

    if verify and not dry_run:
        verify_removed_from_toc(auth, journal, issue_id, results)
    return results
