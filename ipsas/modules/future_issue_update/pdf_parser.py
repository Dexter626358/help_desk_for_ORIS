"""Lightweight PDF checks: presence, page count, first-page text."""

from __future__ import annotations

import logging
from pathlib import Path

from ipsas.modules.future_issue_update.models import Article, PdfCheck
from ipsas.modules.future_issue_update.normalize import page_span

logger = logging.getLogger(__name__)


def check_article_pdf(article: Article, directory: Path) -> PdfCheck:
    filename = article.pdf_filename or ""
    expected = page_span(article.pages_from, article.pages_to)
    check = PdfCheck(filename=filename, expected_pages=expected)
    if not filename:
        check.warning = "В XML не указан PDF-файл"
        return check

    path = directory / filename
    check.exists = path.is_file()
    if not check.exists:
        check.warning = f"Файл не найден: {filename}"
        return check

    try:
        from pypdf import PdfReader

        reader = PdfReader(str(path))
        check.page_count = len(reader.pages)
        if reader.pages:
            check.first_page_text = (reader.pages[0].extract_text() or "")[:2000]
        if expected is not None and check.page_count != expected:
            check.warning = (
                f"Число страниц PDF ({check.page_count}) "
                f"не совпадает с диапазоном XML ({expected})"
            )
    except Exception as exc:  # noqa: BLE001
        logger.warning("Не удалось прочитать PDF %s: %s", path, exc)
        check.warning = f"PDF не разобран: {exc}"
    return check


def check_issue_pdfs(articles: list[Article], directory: Path | str) -> list[PdfCheck]:
    folder = Path(directory)
    results: list[PdfCheck] = []
    for article in articles:
        check = check_article_pdf(article, folder)
        article.pdf_check = check
        results.append(check)
    return results


def find_full_issue_pdf(directory: Path | str) -> Path | None:
    folder = Path(directory)
    candidates = sorted(folder.glob("*.pdf"), key=lambda p: p.stat().st_size, reverse=True)
    for path in candidates:
        if path.name.lower() in {f"{i}.pdf" for i in range(1, 100)}:
            continue
        return path
    return None
