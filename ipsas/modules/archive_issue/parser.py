"""Разбор URL и HTML содержания будущего выпуска (issueToc)."""

from __future__ import annotations

import re
from html import unescape
from urllib.parse import urlparse

from bs4 import BeautifulSoup, Tag

from ipsas.modules.archive_by_sender.parser import submission_url
from ipsas.modules.archive_issue.models import IssueArticle

_ISSUE_URL_RE = re.compile(
    r"/(?P<journal>[^/]+)/(?:editor/issueToc|editor/issueData)/(?P<issue_id>\d+)",
    re.I,
)
_SUBMISSION_ID_RE = re.compile(r"/editor/submission/(\d+)", re.I)
_PAGES_NAME_RE = re.compile(r"^pages\[(\d+)\]$")
_TOC_MARKERS_RE = re.compile(
    r"issueToc|id=[\"']article-|name=[\"']pages\[",
    re.I,
)


def parse_issue_ref(url: str) -> tuple[str, str, int]:
    """Вернуть (base_url, journal_path, issue_id) из ссылки editor/issueToc."""
    raw = (url or "").strip()
    if not raw:
        raise ValueError("Укажите ссылку на будущий выпуск (issueToc)")
    if "://" not in raw:
        raw = "https://" + raw
    parsed = urlparse(raw)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"Некорректный URL: {url}")
    match = _ISSUE_URL_RE.search(parsed.path or "")
    if not match:
        raise ValueError(
            "Ожидается ссылка вида "
            "…/JOURNAL/editor/issueToc/ID или …/JOURNAL/editor/issueData/ID"
        )
    journal = match.group("journal")
    issue_id = int(match.group("issue_id"))
    base = f"{parsed.scheme}://{parsed.netloc}"
    return base.rstrip("/"), journal, issue_id


def issue_toc_url(base_url: str, journal: str, issue_id: int) -> str:
    return f"{base_url.rstrip('/')}/{journal}/editor/issueToc/{issue_id}"


def looks_like_issue_toc(html: str) -> bool:
    return bool(_TOC_MARKERS_RE.search(html or ""))


def parse_issue_toc(
    html: str,
    *,
    base_url: str,
    journal: str,
) -> list[IssueArticle]:
    """Извлечь все статьи из HTML editor/issueToc, даже без интервала страниц."""
    soup = BeautifulSoup(html or "", "html.parser")
    content = soup.find(id="content") or soup
    if not isinstance(content, Tag):
        return []

    articles: list[IssueArticle] = []
    seen: set[int] = set()
    current_section = ""
    for node in content.find_all(["h4", "tr"]):
        if not isinstance(node, Tag):
            continue
        if node.name == "h4":
            current_section = node.get_text(" ", strip=True)
            current_section = re.sub(r"[\u2191\u2193]+", "", current_section).strip()
            continue
        row_id = str(node.get("id") or "")
        if not row_id.startswith("article-"):
            continue
        article = _article_from_row(
            node,
            base_url=base_url,
            journal=journal,
            section=current_section,
        )
        if article is None or article.article_id in seen:
            continue
        seen.add(article.article_id)
        articles.append(article)
    return articles


def _article_from_row(
    node: Tag,
    *,
    base_url: str,
    journal: str,
    section: str,
) -> IssueArticle | None:
    article_id: int | None = None
    title = ""
    link = node.find("a", href=_SUBMISSION_ID_RE)
    if isinstance(link, Tag):
        href = str(link.get("href") or "")
        match = _SUBMISSION_ID_RE.search(href)
        if match:
            article_id = int(match.group(1))
        title = unescape(link.get_text(" ", strip=True))

    pages = ""
    pages_input = node.find("input", attrs={"name": _PAGES_NAME_RE})
    if isinstance(pages_input, Tag):
        pages = str(pages_input.get("value") or "")
        if article_id is None:
            name = str(pages_input.get("name") or "")
            match = _PAGES_NAME_RE.match(name)
            if match:
                article_id = int(match.group(1))

    if article_id is None:
        return None

    cells = [c.get_text(" ", strip=True) for c in node.find_all("td")]
    authors = cells[1] if len(cells) > 1 else ""
    return IssueArticle(
        article_id=article_id,
        title=title or f"article {article_id}",
        authors=authors,
        section=section,
        pages=pages,
        url=submission_url(base_url, journal, article_id),
    )


def article_in_toc(html: str, article_id: int) -> bool:
    return f"/editor/submission/{article_id}" in (html or "")
