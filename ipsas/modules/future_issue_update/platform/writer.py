"""POST executor. Disabled unless safety.allow_write is true."""

from __future__ import annotations

import json
import logging
import re
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable
from urllib.parse import urljoin

from bs4 import BeautifulSoup, Tag

from ipsas.modules.future_issue_update.audit import append_audit
from ipsas.modules.future_issue_update.author_match import (
    AuthorIdentity,
    PlatformAuthorSlot,
)
from ipsas.modules.future_issue_update.config import AppConfig
from ipsas.modules.future_issue_update.models import (
    ArticlePlan,
    ChangeAction,
    ChangePlan,
    Issue,
)
from html import unescape

from ipsas.modules.future_issue_update.normalize import (
    comparable_rich_text,
    has_inline_markup,
    normalize_text,
    split_keywords,
    strip_html,
)

if TYPE_CHECKING:
    from ipsas.modules.future_issue_update.pipeline import PlatformHttpClient

logger = logging.getLogger(__name__)

_GALLEY_ID_RE = re.compile(r"galleyId=(\d+)", re.I)
_AUTHOR_PHONE_NAME_RE = re.compile(
    r"authors\[(\d+)]\[phone]",
    re.I,
)


class WriteDisabledError(RuntimeError):
    """Writes are turned off in config."""


class WriteAbortedError(RuntimeError):
    """A POST failed; remaining articles were not updated."""


_SKIP_INPUT_TYPES = {"file", "image", "submit", "button", "reset"}
_SKIP_NAMES = {
    "remove",
    "addAuthor",
    "delAuthor",
    "deletedAuthors",
    "addFund",
    "excludeDoi",
    "excludeEdn",
    "clearIssueObjects_doi",
    "excludeIssueObjects_doi",
    "clearIssueObjects_edn",
    "excludeIssueObjects_edn",
    "coverPage",
    "styleFile",
    "layoutFile",
    "galleyFile",
}


def _forbidden_name(name: str, extra: list[str]) -> bool:
    base = name.split("[", 1)[0]
    if base in _SKIP_NAMES or name in _SKIP_NAMES:
        return True
    return base in extra or name in extra


def _pdf_galley_names(html_text: str) -> list[str]:
    soup = BeautifulSoup(html_text, "html.parser")
    names: list[str] = []
    for link in soup.find_all("a", class_="file"):
        text = link.get_text(strip=True)
        if text.lower().endswith(".pdf"):
            names.append(text)
    return names


def _galley_ids(html_text: str) -> set[str]:
    return set(_GALLEY_ID_RE.findall(html_text or ""))


def _hidden_galley_show_urls(html_text: str, page_url: str = "") -> dict[str, str]:
    """Map galleyId → absolute URL of the «Показывать» (make visible) action."""
    soup = BeautifulSoup(html_text, "html.parser")
    found: dict[str, str] = {}
    for link in soup.find_all("a", href=True):
        if not isinstance(link, Tag):
            continue
        href = unescape(str(link.get("href") or ""))
        if "invisibleGalley" not in href:
            continue
        normalized = href.replace("&amp;", "&")
        if "invisible=1" not in normalized:
            continue
        match = _GALLEY_ID_RE.search(normalized)
        if not match:
            continue
        found[match.group(1)] = urljoin(page_url, href) if page_url else href
    return found


def collect_form_fields(html_text: str, form_action_substr: str | None = None) -> dict[str, str]:
    soup = BeautifulSoup(html_text, "html.parser")
    form = None
    if form_action_substr:
        for candidate in soup.find_all("form"):
            action = str(candidate.get("action") or "")
            if form_action_substr in action:
                form = candidate
                break
    if form is None:
        form = (
            soup.find("form", id="metadataNew")
            or soup.find("form", id="metadata")
            or soup.find("form", id="issue")
            or soup.find("form")
        )
    if not isinstance(form, Tag):
        return {}
    data: dict[str, str] = {}
    for node in form.find_all(["input", "textarea", "select"]):
        if not isinstance(node, Tag):
            continue
        name = str(node.get("name") or "")
        if not name or _forbidden_name(name, []):
            continue
        input_type = str(node.get("type") or "").lower()
        if input_type in _SKIP_INPUT_TYPES:
            continue
        if node.name == "textarea":
            data[name] = unescape(node.decode_contents() or "")
        elif node.name == "select":
            selected = node.find("option", selected=True)
            if isinstance(selected, Tag):
                data[name] = str(selected.get("value") or "")
        elif input_type in {"checkbox", "radio"}:
            if node.has_attr("checked"):
                data[name] = str(node.get("value") or "1")
        else:
            data[name] = str(node.get("value") or "")
    return data


def _input_value(html_text: str, name: str) -> str:
    data = collect_form_fields(html_text, "saveMetadata")
    if name in data:
        return data[name]
    data = collect_form_fields(html_text)
    if name in data:
        return data[name]
    soup = BeautifulSoup(html_text, "html.parser")
    node = soup.find(attrs={"name": name})
    if isinstance(node, Tag) and node.name == "textarea":
        return unescape(node.decode_contents() or "")
    if isinstance(node, Tag):
        return str(node.get("value") or "")
    return ""


def _author_ids_from_metadata(html_text: str) -> list[str]:
    soup = BeautifulSoup(html_text, "html.parser")
    ids: list[str] = []
    idx = 0
    while True:
        node = soup.find("input", attrs={"name": f"authors[{idx}][authorId]"})
        if not isinstance(node, Tag):
            break
        ids.append(str(node.get("value") or ""))
        idx += 1
    return ids


_EDIT_AUTHOR_ONCLICK_RE = re.compile(
    r"openEditionWindow\(\s*'author'\s*,\s*[^,]+,\s*'([^']*)'\s*,\s*'(\d+)'",
    re.I,
)


def _author_slots_from_edit_links(html_text: str) -> list[str]:
    """authorId по кнопкам «Править» (у нового автора id пустой)."""
    by_index: dict[int, str] = {}
    for match in _EDIT_AUTHOR_ONCLICK_RE.finditer(html_text or ""):
        author_id = match.group(1)
        idx = int(match.group(2))
        by_index[idx] = author_id
    if not by_index:
        return []
    return [by_index.get(i, "") for i in range(max(by_index) + 1)]


def _author_slot_count(html_text: str) -> int:
    """Число слотов авторов: authorId, «Править», или authorButton."""
    ids = _author_ids_from_metadata(html_text)
    from_links = _author_slots_from_edit_links(html_text)
    soup = BeautifulSoup(html_text, "html.parser")
    buttons = soup.find_all("input", attrs={"id": re.compile(r"^author\[\d+]button$")})
    return max(len(ids), len(from_links), len(buttons))


def _author_ids_prefer_links(html_text: str) -> list[str]:
    """Слоты с id: скрытые input, иначе из onclick «Править» (id может быть '')."""
    ids = _author_ids_from_metadata(html_text)
    from_links = _author_slots_from_edit_links(html_text)
    if len(from_links) > len(ids):
        # Дополняем/заменяем хвост пустыми id из ссылок
        merged = list(ids)
        while len(merged) < len(from_links):
            merged.append(from_links[len(merged)])
        for i, link_id in enumerate(from_links):
            if i < len(merged) and not merged[i] and link_id:
                merged[i] = link_id
        return merged
    return ids if ids else from_links


def _is_author_content_field(name: str) -> bool:
    if not name.startswith("authors["):
        return False
    return "[authorId]" not in name and "[seq]" not in name


def _with_metadata_flags(
    payload: dict[str, str],
    *,
    add_author: bool = False,
    del_author_index: int | None = None,
    deleted_authors: str | None = None,
    keep_author_content: bool = False,
    move_author_dir: str | None = None,
    move_author_index: int | None = None,
) -> dict[str, str]:
    """Hidden flags from viewMetadata; skipped by collect_form_fields on purpose."""
    if keep_author_content:
        clean = dict(payload)
    else:
        clean = {k: v for k, v in payload.items() if not _is_author_content_field(k)}
    clean["addAuthor"] = "1" if add_author else "0"
    if del_author_index is not None:
        clean["delAuthor"] = "1"
        clean["delAuthorIndex"] = str(del_author_index)
    else:
        clean["delAuthor"] = "0"
        clean["delAuthorIndex"] = clean.get("delAuthorIndex") or ""
    if deleted_authors is not None:
        clean["deletedAuthors"] = deleted_authors
    else:
        clean["deletedAuthors"] = clean.get("deletedAuthors") or ""
    clean["deletedFunds"] = clean.get("deletedFunds") or ""
    clean["deletedFund"] = clean.get("deletedFund") or ""
    if move_author_dir is not None and move_author_index is not None:
        clean["moveAuthor"] = "1"
        clean["moveAuthorDir"] = move_author_dir
        clean["moveAuthorIndex"] = str(move_author_index)
    else:
        clean["moveAuthor"] = clean.get("moveAuthor") or "0"
        clean["moveAuthorDir"] = clean.get("moveAuthorDir") or ""
        clean["moveAuthorIndex"] = clean.get("moveAuthorIndex") or ""
    clean["changeLanguage"] = clean.get("changeLanguage") or "0"
    return clean


def _append_deleted_author(existing: str, author_id: str) -> str:
    parts = [p for p in (existing or "").split(":") if p]
    if author_id and author_id not in parts:
        parts.append(author_id)
    return ":".join(parts)


def _extract_author_phones_from_html(html_text: str) -> dict[int, str]:
    """authors[i][phone] → сырое значение (viewMetadata / editMetadata)."""
    soup = BeautifulSoup(html_text or "", "html.parser")
    found: dict[int, str] = {}
    for node in soup.find_all(["input", "textarea"]):
        if not isinstance(node, Tag):
            continue
        name = str(node.get("name") or "")
        m = _AUTHOR_PHONE_NAME_RE.fullmatch(name)
        if not m:
            continue
        idx = int(m.group(1))
        if node.name == "textarea":
            found[idx] = unescape(node.decode_contents() or "")
        else:
            found[idx] = str(node.get("value") or "")
    return found


def _parse_authors_delete_ids(raw: str) -> list[str]:
    """План authors.delete.new: «целевое_число|id:id» или устаревшее «число» / «id:id»."""
    text = (raw or "").strip()
    if not text:
        return []
    if "|" in text:
        _count, _, ids_part = text.partition("|")
        return [p for p in ids_part.split(":") if p]
    parts = [p for p in text.split(":") if p]
    # Одно короткое число — только целевой count (старый формат плана), без id.
    if len(parts) == 1 and parts[0].isdigit() and len(parts[0]) <= 3:
        return []
    return parts


def _extract_form_errors(html_text: str) -> str | None:
    """Текст pkp_form_error из ответа saveMetadata (как в eng_metadata)."""
    if "pkp_form_error" not in html_text and "formErrors" not in html_text:
        return None
    messages: list[str] = []
    for m in re.finditer(
        r'<ul class="pkp_form_error_list">(.*?)</ul>',
        html_text,
        re.I | re.S,
    ):
        for li in re.finditer(r"<li\b[^>]*>(.*?)</li>", m.group(1), re.I | re.S):
            raw = re.sub(r"<[^>]+>", " ", li.group(1))
            msg = " ".join(raw.split())
            if not msg:
                continue
            if "document.getElementsByName" in msg:
                if "имя" in msg.lower() or "name" in msg.lower():
                    messages.append("Необходимо указать имя каждого автора")
                continue
            if msg not in messages:
                messages.append(msg)
    if messages:
        return "; ".join(messages[:5])
    if "pkp_form_error" in html_text:
        return "форма вернула ошибки валидации"
    return None


def _values_match(got: str, expected: str) -> bool:
    """Считать сохранение успешным, если контент совпал с учётом нормализации платформы.

    OJS часто: UPPERCASE для en-title, ведущие \\n в textarea abstract, <p>/<br>.
    """
    from difflib import SequenceMatcher

    got_c = comparable_rich_text(got)
    exp_c = comparable_rich_text(expected)
    if got_c == exp_c:
        return True
    # Регистр: «Phytoplankton…» vs «PHYTOPLANKTON…»
    if got_c.casefold() == exp_c.casefold():
        return True
    if has_inline_markup(expected):
        # Разметка могла съехать — сравниваем текст без тегов, без регистра
        if normalize_text(got) == normalize_text(expected):
            return True
        # TinyMCE иногда слегка портит текст — допускаем высокую схожесть
        g_n, e_n = normalize_text(got), normalize_text(expected)
        if e_n and SequenceMatcher(None, g_n, e_n).ratio() >= 0.92:
            return True
        return False
    left = strip_html(got).strip()
    right = strip_html(expected).strip()
    if left == right or left.casefold() == right.casefold():
        return True
    # Подстрока только для длинных текстов (abstract/aff): иначе «Э.» ∈ «Эльмира»
    if right and len(right) > 40 and right.casefold() in left.casefold():
        return True
    if normalize_text(got) == normalize_text(expected):
        return True
    g_n, e_n = normalize_text(got), normalize_text(expected)
    if e_n and len(e_n) > 40 and SequenceMatcher(None, g_n, e_n).ratio() >= 0.92:
        return True
    left_kw = split_keywords(left)
    right_kw = split_keywords(right)
    return len(right_kw) > 1 and left_kw == right_kw


class IssueWriter:
    def __init__(self, client: "PlatformHttpClient", config: AppConfig) -> None:
        self.client = client
        self.config = config

    def execute(
        self,
        platform_issue: Issue,
        plan: ChangePlan,
        pdf_dir: Path | str | None = None,
        *,
        on_progress: Callable[[dict[str, Any]], None] | None = None,
    ) -> list[str]:
        if not self.config.safety.allow_write:
            raise WriteDisabledError(
                "Запись выключена (safety.allow_write=false). "
                "Прототип работает в режиме dry run."
            )
        results: list[str] = []
        journal = platform_issue.journal_path

        def _progress(payload: dict[str, Any]) -> None:
            if on_progress is None:
                return
            try:
                on_progress(payload)
            except Exception:
                logger.debug("on_progress failed", exc_info=True)

        article_plans = [
            article_plan
            for article_plan in plan.article_plans
            if article_plan.platform_article_id
            and any(
                c.enabled and c.action == ChangeAction.UPDATE
                for c in article_plan.changes
            )
        ]
        total = len(article_plans)
        try:
            if any(c.enabled and c.action == ChangeAction.UPDATE for c in plan.issue_changes):
                _progress(
                    {
                        "stage": "issue",
                        "message": "Обновляю данные выпуска…",
                        "current": 0,
                        "total": total,
                        "done": 0,
                    }
                )
                self._update_issue(platform_issue, plan)
                results.append(f"issue:{platform_issue.platform_issue_id}")
            for index, article_plan in enumerate(article_plans, start=1):
                article_id = article_plan.platform_article_id or ""
                has_pdf = any(
                    c.enabled and c.action == ChangeAction.UPDATE and c.field == "pdf"
                    for c in article_plan.changes
                )
                _progress(
                    {
                        "stage": "article",
                        "message": (
                            f"Обновляю статью {index} из {total}"
                            f" (ID {article_id})"
                        ),
                        "current": index,
                        "total": total,
                        "done": index - 1,
                        "article_id": article_id,
                        "xml_index": article_plan.xml_index,
                        "has_pdf": has_pdf,
                    }
                )
                self._update_article(
                    journal,
                    article_plan,
                    platform_issue,
                    pdf_dir,
                    on_progress=(
                        (
                            lambda detail, idx=index, aid=article_id, xid=article_plan.xml_index: _progress(
                                {
                                    "stage": detail.get("stage") or "article",
                                    "message": detail.get("message")
                                    or f"Статья {idx} из {total}",
                                    "current": idx,
                                    "total": total,
                                    "done": idx - 1,
                                    "article_id": aid,
                                    "xml_index": xid,
                                }
                            )
                        )
                        if on_progress
                        else None
                    ),
                )
                results.append(f"article:{article_id}")
                _progress(
                    {
                        "stage": "article_done",
                        "message": f"Готово: статья {index} из {total}",
                        "current": index,
                        "total": total,
                        "done": index,
                        "article_id": article_id,
                        "xml_index": article_plan.xml_index,
                    }
                )
        except Exception as exc:
            append_audit(
                event="write_aborted",
                object_id=platform_issue.platform_issue_id or "",
                error=str(exc),
            )
            raise WriteAbortedError(str(exc)) from exc
        return results

    def _update_issue(self, platform_issue: Issue, plan: ChangePlan) -> None:
        cfg = self.config
        journal = platform_issue.journal_path
        issue_id = platform_issue.platform_issue_id or ""
        get_url = cfg.format_url(cfg.platform.urls.issue_data, journal=journal, issue_id=issue_id)
        post_url = cfg.format_url(cfg.platform.urls.edit_issue, journal=journal, issue_id=issue_id)
        html = self.client.get_text(get_url)
        payload = collect_form_fields(html, "editIssue")
        mapping = {"volume": "volume", "number": "number", "year": "year", "pages": "pages"}
        for change in plan.issue_changes:
            if change.enabled and change.field in mapping:
                payload[mapping[change.field]] = change.new
        self._post_and_verify(post_url, payload, get_url, issue_id, list(mapping))

    def _assert_url_allowed(self, url: str) -> None:
        for frag in self.config.platform.forbidden_paths:
            if frag and frag in url:
                raise WriteAbortedError(f"Запрещённый путь: {frag}")

    def _update_article(
        self,
        journal: str,
        article_plan: ArticlePlan,
        platform_issue: Issue,
        pdf_dir: Path | str | None = None,
        *,
        on_progress: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        cfg = self.config
        article_id = article_plan.platform_article_id or ""
        by_field = {c.field: c for c in article_plan.changes if c.enabled}

        def _progress(payload: dict[str, Any]) -> None:
            if on_progress is None:
                return
            try:
                on_progress(payload)
            except Exception:
                logger.debug("article on_progress failed", exc_info=True)

        meta_prefixes = {
            "title",
            "abstract",
            "keywords",
            "doi",
            "udk",
            "art_type",
            "citations",
            "funding",
        }
        meta_fields = [f for f in by_field if f.split(".")[0] in meta_prefixes]
        author_fields = [
            f for f in by_field if f == "authors.create" or f.startswith("authors.")
        ]
        author_indexes = sorted(
            {
                int(key.split(".")[1])
                for key in by_field
                if key.startswith("authors.")
                and key != "authors.create"
                and key.split(".")[1].isdigit()
            }
        )
        needed_authors = (max(author_indexes) + 1) if author_indexes else 0
        create = by_field.get("authors.create")
        if create and create.new.isdigit() and (create.old or "0").isdigit():
            needed_authors = max(needed_authors, int(create.new))

        if meta_fields or "authors.create" in by_field or needed_authors:
            get_url = cfg.format_url(
                cfg.platform.urls.view_metadata, journal=journal, article_id=article_id
            )
            post_url = cfg.format_url(cfg.platform.urls.save_metadata, journal=journal)
            # Слоты авторов создаём в _update_authors: addAuthor → сразу «Править»
            # (иначе пустой слот не в БД и следующий addAuthor снова видит старое число).
            if meta_fields:
                html = self.client.get_text(get_url)
                # Телефон из БД блокирует всю saveMetadata — сначала зафиксировать в карточке
                self._persist_required_author_phones(journal, article_id, html)
                html = self.client.get_text(get_url)
                payload = _with_metadata_flags(collect_form_fields(html, "saveMetadata"))
                payload["articleId"] = article_id
                self._ensure_author_phones_in_metadata_payload(
                    journal, article_id, html, payload
                )
                overlay = {
                    key: value
                    for key, value in by_field.items()
                    if key.split(".")[0] in meta_prefixes
                }
                self._apply_metadata_overlay(payload, overlay)
                expected = self._expected_form_values(overlay)
                self._post_and_verify(
                    post_url,
                    payload,
                    get_url,
                    article_id,
                    meta_fields,
                    referer=get_url,
                    multipart=False,
                    expected=expected,
                )

        if author_indexes:
            self._update_authors(journal, article_id, by_field)
        elif "authors.delete" in by_field:
            # Данные авторов уже совпали с XML — в плане только удаление лишних.
            delete_ids = _parse_authors_delete_ids(by_field["authors.delete"].new)
            if delete_ids:
                keep = {
                    aid
                    for aid in self._read_author_slots(journal, article_id)
                    if aid and aid not in set(delete_ids)
                }
                self._delete_unmatched_authors(journal, article_id, keep)
            else:
                raise WriteAbortedError(
                    f"authors.delete без id авторов для статьи {article_id}: "
                    f"{by_field['authors.delete'].new!r}"
                )

        if "pages" in by_field:
            toc_get = cfg.format_url(
                cfg.platform.urls.issue_toc,
                journal=journal,
                issue_id=platform_issue.platform_issue_id or "",
            )
            toc_post = cfg.format_url(
                cfg.platform.urls.update_issue_toc,
                journal=journal,
                issue_id=platform_issue.platform_issue_id or "",
            )
            html = self.client.get_text(toc_get)
            payload = collect_form_fields(html, "updateIssueToc")
            payload[f"pages[{article_id}]"] = by_field["pages"].new
            self._post_and_verify(toc_post, payload, toc_get, article_id, ["pages"])

        date_fields = [f for f in ("date_received", "date_accepted") if f in by_field]
        if date_fields:
            get_url = cfg.format_url(
                cfg.platform.urls.submission_editing, journal=journal, article_id=article_id
            )
            post_url = cfg.format_url(
                cfg.platform.urls.update_scheduling, journal=journal, article_id=article_id
            )
            html = self.client.get_text(get_url)
            payload = collect_form_fields(html, "updateScheduling")
            if "date_received" in by_field:
                payload["dateSubmitted"] = by_field["date_received"].new
            if "date_accepted" in by_field:
                payload["dateAccepted"] = by_field["date_accepted"].new
            self._post_and_verify(post_url, payload, get_url, article_id, date_fields)

        if "pdf" in by_field:
            _progress(
                {
                    "stage": "pdf",
                    "message": f"Загружаю PDF для статьи ID {article_id}…",
                }
            )
            self._upload_article_pdf(journal, article_id, by_field["pdf"].new, pdf_dir)

    def _upload_article_pdf(
        self,
        journal: str,
        article_id: str,
        filename: str,
        pdf_dir: Path | str | None,
    ) -> None:
        """POST the discovered submissionEditing galley upload form."""
        if not pdf_dir:
            raise WriteAbortedError("Не задан каталог PDF")
        safe_name = Path(filename).name
        if safe_name != filename.strip() or not safe_name.lower().endswith(".pdf"):
            raise WriteAbortedError(f"Недопустимое имя PDF: {filename}")
        path = Path(pdf_dir) / safe_name
        if not path.is_file():
            raise WriteAbortedError(f"PDF не найден: {path}")

        get_url = self.config.format_url(
            self.config.platform.urls.submission_editing,
            journal=journal,
            article_id=article_id,
        )
        post_url = self.config.format_url(
            self.config.platform.urls.upload_layout_file, journal=journal
        )
        self._assert_url_allowed(post_url)
        before_html = self.client.get_text(get_url)
        before = _pdf_galley_names(before_html)
        before_ids = _galley_ids(before_html)
        fields = {
            "from": "submissionEditing",
            "articleId": article_id,
            "layoutFileType": "galley",
        }
        append_audit(
            event="post",
            object_url=post_url,
            object_id=article_id,
            fields=["pdf"],
            result="sending",
        )
        status, final_url, body = self.client.request_multipart(
            post_url,
            fields=fields,
            files={"layoutFile": (safe_name, path.read_bytes(), "application/pdf")},
            headers={"Referer": get_url},
        )
        text = body.decode("utf-8", "replace")
        if status >= 400 or "signinForm" in text:
            raise WriteAbortedError(f"POST {post_url} status={status}")
        after_html = self.client.get_text(get_url)
        if "signinForm" in after_html:
            raise WriteAbortedError(f"Проверка GET {get_url}: сессия потеряна")
        after = _pdf_galley_names(after_html)
        if len(after) <= len(before):
            raise WriteAbortedError(
                f"POST uploadLayoutFile: гранка PDF не появилась у статьи {article_id}"
            )
        self._make_new_galleys_visible(journal, article_id, get_url, before_ids, after_html)
        append_audit(
            event="post_verified",
            object_url=final_url,
            object_id=article_id,
            fields=["pdf"],
            result=str(status),
        )

    def _make_new_galleys_visible(
        self,
        journal: str,
        article_id: str,
        editing_url: str,
        before_ids: set[str],
        after_html: str,
    ) -> None:
        """Click «Показывать» (invisibleGalley?invisible=1) for newly uploaded galleys."""
        show_urls = _hidden_galley_show_urls(after_html, editing_url)
        new_ids = _galley_ids(after_html) - before_ids
        targets = [gid for gid in new_ids if gid in show_urls]
        if not targets:
            # Upload may reuse an id path; still show any brand-new hidden PDF galley.
            targets = [gid for gid in show_urls if gid not in before_ids]
        if not targets and show_urls and not before_ids:
            targets = list(show_urls)
        for galley_id in targets:
            show_url = show_urls.get(galley_id) or self.config.format_url(
                self.config.platform.urls.invisible_galley,
                journal=journal,
                article_id=article_id,
                galley_id=galley_id,
            )
            self._assert_url_allowed(show_url)
            append_audit(
                event="get",
                object_url=show_url,
                object_id=article_id,
                fields=["pdf.visible"],
                result="showing",
            )
            page = self.client.get_text(show_url)
            if "signinForm" in page:
                raise WriteAbortedError(
                    f"GET invisibleGalley: сессия потеряна (статья {article_id}, галерея {galley_id})"
                )
        if not targets:
            return
        verify_html = self.client.get_text(editing_url)
        still_hidden = set(_hidden_galley_show_urls(verify_html)) & set(targets)
        if still_hidden:
            raise WriteAbortedError(
                f"Галерея PDF не стала видимой у статьи {article_id}: {sorted(still_hidden)}"
            )
        append_audit(
            event="post_verified",
            object_url=editing_url,
            object_id=article_id,
            fields=["pdf.visible"],
            result="visible",
        )

    def _post_save_metadata(
        self,
        post_url: str,
        payload: dict[str, str],
        *,
        referer: str,
        article_id: str,
        fields: list[str],
    ) -> str:
        """POST saveMetadata; вернуть HTML ответа (тело или follow-up не нужен)."""
        self._assert_url_allowed(post_url)
        append_audit(
            event="post",
            object_url=post_url,
            object_id=article_id,
            fields=fields,
            result="sending",
        )
        status, final_url, body = self.client.request(
            post_url,
            data=payload,
            headers={"Referer": referer},
        )
        text = body.decode("utf-8", "replace")
        if status >= 400 or "signinForm" in text:
            raise WriteAbortedError(f"POST {post_url} status={status}")
        form_error = _extract_form_errors(text)
        if form_error:
            raise WriteAbortedError(
                f"saveMetadata отклонён ({', '.join(fields)}): {form_error}"
            )
        append_audit(
            event="post_verified",
            object_url=final_url,
            object_id=article_id,
            fields=fields,
            result=str(status),
        )
        return text

    def _author_phone_required(
        self,
        journal: str,
        article_id: str,
        html: str,
        *,
        author_id: str | None = None,
        form_idx: int = 0,
    ) -> bool:
        """Телефон обязателен только если форма пометила поле (span.req / required)."""
        from ipsas.modules.future_issue_update.author_validation import (
            is_author_phone_required,
        )

        if is_author_phone_required(html):
            return True
        # viewMetadata часто без label.req — смотрим модалку первого/указанного автора
        ids = _author_ids_prefer_links(html)
        aid = author_id or (ids[form_idx] if form_idx < len(ids) and ids[form_idx] else "")
        if not aid and ids:
            aid = next((x for x in ids if x), "")
            form_idx = next((i for i, x in enumerate(ids) if x), 0)
        if not aid:
            return False
        try:
            edit_url = self.config.format_url(
                self.config.platform.urls.edit_author,
                journal=journal,
                article_id=article_id,
                author_id=aid,
                index=str(form_idx),
            )
            edit_html = self.client.get_text(edit_url)
            return is_author_phone_required(edit_html)
        except Exception:
            logger.debug(
                "phone required check failed article=%s", article_id, exc_info=True
            )
            return False

    def _persist_required_author_phones(
        self,
        journal: str,
        article_id: str,
        html: str,
    ) -> None:
        """Записать корректный phone через editMetadataSave.

        saveMetadata валидирует телефон из БД; одного поля в POST недостаточно.
        """
        from ipsas.modules.future_issue_update.author_validation import (
            ensure_required_author_phone,
            is_author_phone_required,
            is_valid_intl_phone,
        )

        if not self._author_phone_required(journal, article_id, html):
            return

        cfg = self.config
        author_ids = _author_ids_prefer_links(html)
        post_url = cfg.format_url(cfg.platform.urls.edit_metadata_save, journal=journal)
        for idx, author_id in enumerate(author_ids):
            if not author_id:
                continue
            edit_url = cfg.format_url(
                cfg.platform.urls.edit_author,
                journal=journal,
                article_id=article_id,
                author_id=author_id,
                index=str(idx),
            )
            edit_html = self.client.get_text(edit_url)
            if not is_author_phone_required(edit_html):
                continue
            raw = _extract_author_phones_from_html(edit_html).get(idx, "")
            if is_valid_intl_phone(raw):
                continue
            fixed = ensure_required_author_phone(raw)
            payload = collect_form_fields(edit_html, "editMetadataSave")
            if not payload:
                logger.warning(
                    "no editMetadata form for phone fix article=%s authorId=%s",
                    article_id,
                    author_id,
                )
                continue
            payload["type"] = "author"
            payload["articleId"] = article_id
            payload["authorId"] = author_id
            payload["authorIndex"] = str(idx)
            payload[f"authors[{idx}][phone]"] = fixed
            logger.info(
                "persist author phone article=%s slot=%s %r -> %r",
                article_id,
                idx,
                raw,
                fixed,
            )
            status, _final, body = self.client.request(
                post_url,
                data=payload,
                headers={
                    "Referer": edit_url,
                    "X-Requested-With": "XMLHttpRequest",
                    "Accept": "application/json, text/javascript, */*;q=0.01",
                },
            )
            text = body.decode("utf-8", "replace")
            if status >= 400 or "signinForm" in text:
                raise WriteAbortedError(
                    f"Не удалось сохранить телефон автора {author_id}: status={status}"
                )
            try:
                data = json.loads(text)
            except json.JSONDecodeError as exc:
                raise WriteAbortedError(
                    f"editMetadataSave (phone) не JSON: {text[:200]}"
                ) from exc
            if data.get("result") is not True:
                raise WriteAbortedError(
                    f"editMetadataSave (phone) отклонён: {data}"
                )

    def _ensure_author_phones_in_metadata_payload(
        self,
        journal: str,
        article_id: str,
        html: str,
        payload: dict[str, str],
    ) -> None:
        """Подмешать phone в saveMetadata только если поле обязательное.

        Заглушка/нормализация — когда нет корректного ``+…`` (иначе OJS не сохраняет).
        Перед этим лучше вызвать ``_persist_required_author_phones``.
        """
        from ipsas.modules.future_issue_update.author_validation import (
            ensure_required_author_phone,
            is_valid_intl_phone,
        )

        if not self._author_phone_required(journal, article_id, html):
            return

        phones = _extract_author_phones_from_html(html)
        author_ids = _author_ids_prefer_links(html)
        cfg = self.config
        for idx, author_id in enumerate(author_ids):
            if not author_id:
                continue
            raw = phones.get(idx, "")
            if not (raw or "").strip():
                # viewMetadata часто без value — читаем модалку «Править»
                try:
                    edit_url = cfg.format_url(
                        cfg.platform.urls.edit_author,
                        journal=journal,
                        article_id=article_id,
                        author_id=author_id,
                        index=str(idx),
                    )
                    edit_html = self.client.get_text(edit_url)
                    raw = _extract_author_phones_from_html(edit_html).get(idx, "")
                except Exception:
                    logger.debug(
                        "phone read failed article=%s slot=%s",
                        article_id,
                        idx,
                        exc_info=True,
                    )
                    raw = ""
            # Уже корректный — всё равно кладём в POST (поле не в collect_form_fields)
            fixed = ensure_required_author_phone(raw)
            key = f"authors[{idx}][phone]"
            if not is_valid_intl_phone(raw):
                logger.info(
                    "author phone fix article=%s slot=%s %r -> %r",
                    article_id,
                    idx,
                    raw,
                    fixed,
                )
            payload[key] = fixed

    def _ensure_modal_author_phone(
        self,
        payload: dict[str, str],
        form_idx: int,
        *,
        form_html: str = "",
    ) -> None:
        """В модалке правим phone только если обязателен и значение некорректно/пусто."""
        from ipsas.modules.future_issue_update.author_validation import (
            ensure_required_author_phone,
            is_author_phone_required,
            is_valid_intl_phone,
        )

        if not is_author_phone_required(form_html):
            return
        key = f"authors[{form_idx}][phone]"
        raw = payload.get(key, "")
        if is_valid_intl_phone(raw):
            payload[key] = ensure_required_author_phone(raw)
            return
        fixed = ensure_required_author_phone(raw)
        payload[key] = fixed
        logger.info(
            "author modal phone fix form_idx=%s %r -> %r",
            form_idx,
            raw,
            fixed,
        )

    def _click_add_author(self, journal: str, article_id: str) -> str:
        """Кнопка «Добавить автора»: form.addAuthor=1; form.submit() на viewMetadata."""
        cfg = self.config
        get_url = cfg.format_url(
            cfg.platform.urls.view_metadata, journal=journal, article_id=article_id
        )
        post_url = cfg.format_url(cfg.platform.urls.save_metadata, journal=journal)
        html = self.client.get_text(get_url)
        self._persist_required_author_phones(journal, article_id, html)
        html = self.client.get_text(get_url)
        before = _author_slot_count(html)
        payload = _with_metadata_flags(
            collect_form_fields(html, "saveMetadata"), add_author=True
        )
        payload["articleId"] = article_id
        self._ensure_author_phones_in_metadata_payload(
            journal, article_id, html, payload
        )
        payload.pop("delAuthorIndex", None)
        response_html = self._post_save_metadata(
            post_url,
            payload,
            referer=get_url,
            article_id=article_id,
            fields=["addAuthor"],
        )
        after = _author_slot_count(response_html)
        if after > before:
            return response_html
        # Ответ мог быть редиректом — перечитываем viewMetadata
        refreshed = self.client.get_text(get_url)
        after = _author_slot_count(refreshed)
        if after <= before:
            raise WriteAbortedError(
                f"Кнопка «Добавить автора» не добавила слот для статьи {article_id}: "
                f"было {before}, стало {after}"
            )
        return refreshed

    def _read_author_slots(self, journal: str, article_id: str) -> list[str]:
        cfg = self.config
        meta_url = cfg.format_url(
            cfg.platform.urls.view_metadata, journal=journal, article_id=article_id
        )
        html = self.client.get_text(meta_url)
        author_ids = _author_ids_prefer_links(html)
        slot_count = max(_author_slot_count(html), len(author_ids))
        while len(author_ids) < slot_count:
            author_ids.append("")
        return author_ids

    def _slots_from_html(self, html: str) -> list[str]:
        author_ids = _author_ids_prefer_links(html)
        slot_count = max(_author_slot_count(html), len(author_ids))
        while len(author_ids) < slot_count:
            author_ids.append("")
        return author_ids

    def _overlay_for_author(self, by_field: dict, data_idx: int) -> dict:
        prefix = f"authors.{data_idx}."
        return {
            key: change
            for key, change in by_field.items()
            if key.startswith(prefix)
        }

    def _remap_author_overlay(self, overlay: dict, form_idx: int) -> dict:
        """authors.{data}.* → authors.{form_idx}.* для полей модалки."""
        remapped: dict = {}
        for key, change in overlay.items():
            parts = key.split(".")
            if len(parts) < 2 or not parts[1].isdigit():
                remapped[key] = change
                continue
            parts[1] = str(form_idx)
            remapped[".".join(parts)] = change
        return remapped

    def _snapshot_platform_authors(
        self, journal: str, article_id: str
    ) -> list[PlatformAuthorSlot]:
        """Все слоты с authorId и полями из модалки «Править»."""
        cfg = self.config
        author_ids = self._read_author_slots(journal, article_id)
        slots: list[PlatformAuthorSlot] = []
        for form_idx, author_id in enumerate(author_ids):
            if not author_id:
                continue
            get_url = cfg.format_url(
                cfg.platform.urls.edit_author,
                journal=journal,
                article_id=article_id,
                author_id=author_id,
                index=str(form_idx),
            )
            fields = collect_form_fields(
                self.client.get_text(get_url), "editMetadataSave"
            )
            slots.append(
                PlatformAuthorSlot(
                    form_idx=form_idx,
                    author_id=author_id,
                    identity=AuthorIdentity.from_form_fields(fields, form_idx),
                )
            )
        return slots

    def _save_author_modal(
        self,
        journal: str,
        article_id: str,
        form_idx: int,
        author_id: str,
        by_field: dict,
        *,
        data_idx: int | None = None,
        before_ids: set[str] | None = None,
    ) -> None:
        """Модалка «Править»: form_idx — слот на платформе; data_idx — индекс в XML/плане."""
        data_idx = form_idx if data_idx is None else data_idx
        overlay = self._overlay_for_author(by_field, data_idx)
        if not overlay:
            return
        form_overlay = self._remap_author_overlay(overlay, form_idx)
        cfg = self.config
        get_url = cfg.format_url(
            cfg.platform.urls.edit_author,
            journal=journal,
            article_id=article_id,
            author_id=author_id or "",
            index=str(form_idx),
        )
        post_url = cfg.format_url(
            cfg.platform.urls.edit_metadata_save, journal=journal
        )
        form_html = self.client.get_text(get_url)
        payload = collect_form_fields(form_html, "editMetadataSave")
        if not payload:
            raise WriteAbortedError(
                f"Нет формы «Править» автора для слота {form_idx} статьи {article_id} "
                f"(id={author_id!r})"
            )
        payload["type"] = "author"
        payload["articleId"] = article_id
        payload["authorId"] = author_id or payload.get("authorId") or ""
        payload["authorIndex"] = str(form_idx)
        self._apply_metadata_overlay(payload, form_overlay)
        self._ensure_modal_author_phone(payload, form_idx, form_html=form_html)
        expected = None
        if author_id:
            expected = self._expected_form_values(form_overlay)
        self._post_author_save(
            post_url, payload, get_url, article_id, form_idx, expected=expected
        )
        if not author_id:
            self._verify_new_author_saved(
                journal,
                article_id,
                form_overlay,
                before_ids=before_ids or set(),
                data_idx=data_idx,
            )

    def _verify_new_author_saved(
        self,
        journal: str,
        article_id: str,
        form_overlay: dict,
        *,
        before_ids: set[str],
        data_idx: int,
    ) -> None:
        """Новый автор может оказаться не в том index — ищем по новому id / email."""
        cfg = self.config
        html = self.client.get_text(
            cfg.format_url(
                cfg.platform.urls.view_metadata, journal=journal, article_id=article_id
            )
        )
        author_ids = self._slots_from_html(html)
        new_ids = [aid for aid in author_ids if aid and aid not in before_ids]
        email = ""
        last = ""
        for key, change in form_overlay.items():
            if key.endswith("[email]"):
                email = (change.new or "").strip().casefold()
            if "[lastName][ru_RU]" in key:
                last = (change.new or "").strip()

        candidates: list[tuple[int, str]] = []
        for form_idx, aid in enumerate(author_ids):
            if aid and aid in new_ids:
                candidates.append((form_idx, aid))
        if not candidates:
            from ipsas.modules.future_issue_update.normalize import normalize_surname

            last_n = normalize_surname(last)
            for slot in self._snapshot_platform_authors(journal, article_id):
                if email and slot.identity.email == email:
                    candidates.append((slot.form_idx, slot.author_id))
                    break
                if last_n and last_n in slot.identity.last_names():
                    candidates.append((slot.form_idx, slot.author_id))
                    break
        if not candidates:
            raise WriteAbortedError(
                f"После «Править» не найден новый автор XML#{data_idx + 1} "
                f"статьи {article_id} (email={email!r}, last={last!r})"
            )

        form_idx, author_id = candidates[0]
        get_url = cfg.format_url(
            cfg.platform.urls.edit_author,
            journal=journal,
            article_id=article_id,
            author_id=author_id,
            index=str(form_idx),
        )
        after = collect_form_fields(self.client.get_text(get_url), "editMetadataSave")
        # ожидаемые ключи с фактическим form_idx
        expected = self._expected_form_values(form_overlay)
        # если overlay был для другого index — ключи уже с form_idx из remap
        missing: list[str] = []
        for name, want in expected.items():
            # имя поля могло быть authors[old] — сверяем по суффиксу
            got = after.get(name, "")
            if not got:
                suffix = name.split("]", 1)[-1] if "]" in name else name
                for k, v in after.items():
                    if k.endswith(suffix) or k == name:
                        got = v
                        break
            if not _values_match(got, want):
                missing.append(f"{name}: ждали {want[:80]!r}, получили {got[:80]!r}")
        if missing:
            raise WriteAbortedError(
                f"Платформа не сохранила нового автора XML#{data_idx + 1}: "
                + "; ".join(missing[:6])
            )

    def _create_and_fill_author(
        self,
        journal: str,
        article_id: str,
        data_idx: int,
        by_field: dict,
    ) -> None:
        """Кнопка «Добавить автора» → сразу «Править» с данными XML."""
        before_ids = {a for a in self._read_author_slots(journal, article_id) if a}
        html = self._click_add_author(journal, article_id)
        slots = self._slots_from_html(html)
        empty = [i for i, aid in enumerate(slots) if not aid]
        if empty:
            form_idx = empty[0]
            author_id = ""
        else:
            new = [i for i, aid in enumerate(slots) if aid and aid not in before_ids]
            if not new:
                raise WriteAbortedError(
                    f"После «Добавить автора» нет нового слота для XML#{data_idx + 1} "
                    f"статьи {article_id}"
                )
            form_idx = new[0]
            author_id = slots[form_idx]
        self._save_author_modal(
            journal,
            article_id,
            form_idx,
            author_id,
            by_field,
            data_idx=data_idx,
            before_ids=before_ids,
        )

    def _author_index_on_page(self, html: str, author_id: str) -> int | None:
        """Индекс слота для javascript:delAuthor('N') по authorId."""
        ids = _author_ids_prefer_links(html)
        for idx, aid in enumerate(ids):
            if aid == author_id:
                return idx
        return None

    def _delete_unmatched_authors(
        self,
        journal: str,
        article_id: str,
        keep_author_ids: set[str],
    ) -> None:
        """Удалить авторов платформы, не сопоставленных с XML (с конца списка)."""
        for _round in range(32):
            cfg = self.config
            meta_url = cfg.format_url(
                cfg.platform.urls.view_metadata, journal=journal, article_id=article_id
            )
            html = self.client.get_text(meta_url)
            ids = [aid for aid in _author_ids_prefer_links(html) if aid]
            extras = [aid for aid in ids if aid not in keep_author_ids]
            if not extras:
                return
            # С конца списка на странице
            victim_id = None
            victim_idx = None
            for idx in range(len(ids) - 1, -1, -1):
                if ids[idx] not in keep_author_ids:
                    victim_id = ids[idx]
                    victim_idx = idx
                    break
            if victim_id is None or victim_idx is None:
                return
            self._click_del_author(journal, article_id, victim_idx, victim_id)
            after = [aid for aid in self._read_author_slots(journal, article_id) if aid]
            if victim_id in after:
                raise WriteAbortedError(
                    f"Не удалось удалить лишнего автора {victim_id} "
                    f"(слот {victim_idx}) статьи {article_id}"
                )
            logger.info(
                "deleted unmatched author article=%s authorId=%s slot=%s",
                article_id,
                victim_id,
                victim_idx,
            )

    def _click_del_author(
        self,
        journal: str,
        article_id: str,
        form_idx: int,
        author_id: str,
    ) -> None:
        """Как кнопка: <a href=\"javascript:delAuthor('N')\" …>Удалить автора</a>.

        JS: form.delAuthor=1; form.delAuthorIndex=N; form.submit() — полная форма.
        Затем обычный saveMetadata (deletedAuthors из ответа), чтобы зафиксировать в БД.
        """
        cfg = self.config
        get_url = cfg.format_url(
            cfg.platform.urls.view_metadata, journal=journal, article_id=article_id
        )
        post_url = cfg.format_url(cfg.platform.urls.save_metadata, journal=journal)
        html = self.client.get_text(get_url)
        self._persist_required_author_phones(journal, article_id, html)
        html = self.client.get_text(get_url)
        # Актуальный индекс на странице (после предыдущих удалений мог сдвинуться)
        live_idx = self._author_index_on_page(html, author_id)
        if live_idx is None:
            return
        form_idx = live_idx
        before_ids = [aid for aid in _author_ids_prefer_links(html) if aid]
        # Как delAuthor(N): вся форма + delAuthor=1 + delAuthorIndex=N (без своей deletedAuthors)
        payload = _with_metadata_flags(
            collect_form_fields(html, "saveMetadata"),
            del_author_index=form_idx,
            keep_author_content=True,
        )
        payload["articleId"] = article_id
        self._ensure_author_phones_in_metadata_payload(
            journal, article_id, html, payload
        )
        response_html = self._post_save_metadata(
            post_url,
            payload,
            referer=get_url,
            article_id=article_id,
            fields=["delAuthor"],
        )
        after_ids = [aid for aid in _author_ids_prefer_links(response_html) if aid]
        if author_id in after_ids:
            # Ответ мог быть редиректом / урезанным — перечитаем viewMetadata
            response_html = self.client.get_text(get_url)
            after_ids = [aid for aid in _author_ids_prefer_links(response_html) if aid]
        if author_id in after_ids:
            raise WriteAbortedError(
                f"delAuthor({form_idx}) не убрал автора {author_id} "
                f"статьи {article_id} из ответа формы"
            )
        # Зафиксировать: save как «Сохранить» — deletedAuthors из ответа (поле в _SKIP_NAMES)
        resp_fields = collect_form_fields(response_html, "saveMetadata")
        deleted = _append_deleted_author(
            _input_value(response_html, "deletedAuthors"), author_id
        )
        persist = _with_metadata_flags(
            resp_fields,
            deleted_authors=deleted,
            keep_author_content=True,
        )
        persist["articleId"] = article_id
        self._ensure_author_phones_in_metadata_payload(
            journal, article_id, response_html, persist
        )
        self._post_save_metadata(
            post_url,
            persist,
            referer=get_url,
            article_id=article_id,
            fields=["deletedAuthors"],
        )
        final_ids = [aid for aid in self._read_author_slots(journal, article_id) if aid]
        if author_id in final_ids:
            raise WriteAbortedError(
                f"Автор {author_id} снова на месте после save статьи {article_id} "
                f"(было {before_ids!r})"
            )

    def _omit_bad_orcids_from_plan(self, by_field: dict, indexes: list[int]) -> dict:
        """Убрать из плана ORCID с неверным форматом или дубли в статье."""
        from ipsas.modules.future_issue_update.author_validation import (
            author_from_plan_overlay,
            validate_authors,
        )

        write_by_field = dict(by_field)
        plan_authors = [
            author_from_plan_overlay(self._overlay_for_author(by_field, idx))
            for idx in indexes
        ]
        # required_locales не важны для orcid_ok — передаём ru_RU-заглушку
        statuses = validate_authors(plan_authors, required_locales=["ru_RU"])
        for pos, data_idx in enumerate(indexes):
            st = statuses[pos]
            # Не блокируем запись по ФИО/email здесь: план уже отфильтровал enabled.
            # Только не отправляем плохой/дублирующий ORCID.
            if not st.orcid_ok or st.orcid_reasons:
                key = f"authors.{data_idx}.orcid"
                if key in write_by_field:
                    write_by_field.pop(key, None)
                    logger.warning(
                        "omit ORCID xml_idx=%s: %s",
                        data_idx,
                        "; ".join(st.orcid_reasons) or "orcid_ok=False",
                    )
            # Create без фамилии/email в overlay — не создаём.
            # Matched (есть bind): не трогаем content-поля — в плане могут быть
            # только firstName/middle/orcid/… без lastName/email (они уже совпали).
            overlay = self._overlay_for_author(write_by_field, data_idx)
            bind_key = f"authors.{data_idx}.platformAuthorId"
            bind_id = ""
            if bind_key in write_by_field:
                bind_id = (getattr(write_by_field[bind_key], "new", None) or "").strip()
            if bind_id:
                continue
            has_identity = any(
                k.endswith((".lastName.ru_RU", ".lastName.en_US", ".email"))
                for k in overlay
            )
            if not has_identity and not st.writable:
                for key in list(write_by_field):
                    if key.startswith(f"authors.{data_idx}."):
                        write_by_field.pop(key, None)
                logger.warning(
                    "skip incomplete author overlay xml_idx=%s: %s",
                    data_idx,
                    "; ".join(st.reasons),
                )
        return write_by_field

    def _author_content_fields(self, by_field: dict, data_idx: int) -> dict:
        """Поля автора для модалки без служебного platformAuthorId."""
        prefix = f"authors.{data_idx}."
        bind = f"authors.{data_idx}.platformAuthorId"
        return {
            key: change
            for key, change in by_field.items()
            if key.startswith(prefix) and key != bind
        }

    def _form_idx_for_author_id(
        self, journal: str, article_id: str, author_id: str
    ) -> int | None:
        slots = self._read_author_slots(journal, article_id)
        for idx, aid in enumerate(slots):
            if aid == author_id:
                return idx
        return None

    def _update_authors(self, journal: str, article_id: str, by_field: dict) -> None:
        """Создать/обновить по bind из плана (platformAuthorId), без rematch."""
        indexes = sorted(
            {
                int(key.split(".")[1])
                for key in by_field
                if key.startswith("authors.")
                and key != "authors.create"
                and key.split(".")[1].isdigit()
            }
        )
        if not indexes:
            create = by_field.get("authors.create")
            if not create:
                return
            return

        write_by_field = self._omit_bad_orcids_from_plan(by_field, indexes)
        indexes = sorted(
            {
                int(key.split(".")[1])
                for key in write_by_field
                if key.startswith("authors.")
                and key != "authors.create"
                and key.split(".")[1].isdigit()
            }
        )
        if not indexes:
            delete_change = by_field.get("authors.delete")
            if delete_change:
                delete_ids = set(_parse_authors_delete_ids(delete_change.new))
                all_ids = {
                    aid for aid in self._read_author_slots(journal, article_id) if aid
                }
                self._delete_unmatched_authors(
                    journal, article_id, all_ids - delete_ids
                )
            return

        created_by_idx: dict[int, str] = {}
        updated_ids: set[str] = set()
        # Целевой порядок XML: data_idx → platform authorId
        order_ids: dict[int, str] = {}

        for data_idx in indexes:
            bind_key = f"authors.{data_idx}.platformAuthorId"
            bind_change = write_by_field.get(bind_key)
            bind_id = (
                (getattr(bind_change, "new", None) or "").strip() if bind_change else ""
            )
            author_fields = self._author_content_fields(write_by_field, data_idx)
            # Только bind без диффов — слот уже совпал, писать нечего
            if bind_id and not author_fields:
                updated_ids.add(bind_id)
                order_ids[data_idx] = bind_id
                continue
            if not author_fields and not bind_change:
                continue

            if bind_id:
                form_idx = self._form_idx_for_author_id(journal, article_id, bind_id)
                if form_idx is None:
                    raise WriteAbortedError(
                        f"В плане authors.{data_idx}.platformAuthorId={bind_id}, "
                        f"но слот не найден у статьи {article_id}"
                    )
                if author_fields:
                    self._save_author_modal(
                        journal,
                        article_id,
                        form_idx,
                        bind_id,
                        author_fields,
                        data_idx=data_idx,
                    )
                updated_ids.add(bind_id)
                order_ids[data_idx] = bind_id
                continue

            # create: пустой bind
            if not author_fields:
                logger.warning(
                    "skip create xml_idx=%s article=%s: нет полей автора в плане",
                    data_idx,
                    article_id,
                )
                continue
            before = {a for a in self._read_author_slots(journal, article_id) if a}
            self._create_and_fill_author(
                journal, article_id, data_idx, author_fields
            )
            after = {a for a in self._read_author_slots(journal, article_id) if a}
            new_ids = after - before
            if len(new_ids) == 1:
                created_by_idx[data_idx] = next(iter(new_ids))
            elif new_ids:
                # Несколько новых — берём последний в текущем списке слотов
                slots = [a for a in self._read_author_slots(journal, article_id) if a]
                for aid in reversed(slots):
                    if aid in new_ids:
                        created_by_idx[data_idx] = aid
                        break
            if data_idx in created_by_idx:
                order_ids[data_idx] = created_by_idx[data_idx]

        logger.info(
            "author sync article=%s updated=%s created=%s",
            article_id,
            sorted(updated_ids),
            sorted(created_by_idx.values()),
        )

        # Удаляем только по authors.delete из плана.
        delete_change = by_field.get("authors.delete")
        if delete_change:
            delete_ids = set(_parse_authors_delete_ids(delete_change.new))
            all_ids = {
                aid for aid in self._read_author_slots(journal, article_id) if aid
            }
            keep_ids = all_ids - delete_ids
            logger.info(
                "author sync article=%s keep=%s delete_ids=%s",
                article_id,
                sorted(keep_ids),
                sorted(delete_ids),
            )
            self._delete_unmatched_authors(journal, article_id, keep_ids)

        target_order = [
            order_ids[idx] for idx in sorted(order_ids) if order_ids.get(idx)
        ]
        if len(target_order) >= 2:
            self._reorder_authors(journal, article_id, target_order)

    def _reorder_authors(
        self,
        journal: str,
        article_id: str,
        target_ids: list[str],
    ) -> None:
        """Выровнять порядок как в XML одним saveMetadata через authors[N][seq].

        UI moveAuthor в нашем POST не закрепляет порядок; надёжно — выставить
        seq = позиция в целевом списке XML.
        """
        if len(target_ids) < 2:
            return
        cfg = self.config
        get_url = cfg.format_url(
            cfg.platform.urls.view_metadata, journal=journal, article_id=article_id
        )
        post_url = cfg.format_url(cfg.platform.urls.save_metadata, journal=journal)
        html = self.client.get_text(get_url)
        current = [aid for aid in _author_ids_prefer_links(html) if aid]
        present = [aid for aid in target_ids if aid in current]
        if len(present) < 2:
            return
        if current[: len(present)] == present:
            logger.info("author order ok article=%s order=%s", article_id, present)
            return
        want_seq = {aid: str(i + 1) for i, aid in enumerate(present)}
        extra = [aid for aid in current if aid not in want_seq]
        for i, aid in enumerate(extra, start=len(present) + 1):
            want_seq[aid] = str(i)

        payload = _with_metadata_flags(
            collect_form_fields(html, "saveMetadata"),
            keep_author_content=True,
        )
        payload["articleId"] = article_id
        payload["moveAuthor"] = "0"
        for idx, aid in enumerate(current):
            seq = want_seq.get(aid)
            if seq is None:
                continue
            payload[f"authors[{idx}][seq]"] = seq
            payload[f"authors[{idx}][authorId]"] = aid

        self._post_save_metadata(
            post_url,
            payload,
            referer=get_url,
            article_id=article_id,
            fields=["authors.seq"],
        )
        after = [aid for aid in self._read_author_slots(journal, article_id) if aid]
        if after[: len(present)] != present:
            raise WriteAbortedError(
                f"Не удалось выровнять порядок авторов статьи {article_id}: "
                f"ждали {present!r}, получили {after!r}"
            )
        logger.info("author order set article=%s order=%s", article_id, present)

    def _post_author_save(
        self,
        post_url: str,
        payload: dict[str, str],
        referer: str,
        article_id: str,
        idx: int,
        expected: dict[str, str] | None = None,
    ) -> None:
        self._assert_url_allowed(post_url)
        append_audit(
            event="post",
            object_url=post_url,
            object_id=article_id,
            fields=[f"authors.{idx}"],
            result="sending",
        )
        status, final_url, body = self.client.request(
            post_url,
            data=payload,
            headers={
                "Referer": referer,
                "X-Requested-With": "XMLHttpRequest",
                "Accept": "application/json, text/javascript, */*;q=0.01",
            },
        )
        text = body.decode("utf-8", "replace")
        if status >= 400 or "signinForm" in text:
            raise WriteAbortedError(f"POST {post_url} status={status}")
        try:
            data = json.loads(text)
        except json.JSONDecodeError as exc:
            raise WriteAbortedError(
                f"editMetadataSave не вернул JSON: {text[:240]}"
            ) from exc
        if data.get("result") is not True:
            raise WriteAbortedError(f"editMetadataSave отклонён: {data}")
        if expected:
            verify_html = self.client.get_text(referer)
            after = collect_form_fields(verify_html, "editMetadataSave")
            missing: list[str] = []
            for name, want in expected.items():
                got = after.get(name, "")
                if not _values_match(got, want):
                    missing.append(f"{name}: ждали {want[:80]!r}, получили {got[:80]!r}")
            if missing:
                raise WriteAbortedError(
                    f"Платформа не сохранила автора {idx + 1}: " + "; ".join(missing[:6])
                )
        append_audit(
            event="post_verified",
            object_url=final_url,
            object_id=article_id,
            fields=[f"authors.{idx}"],
            result=str(status),
        )

    def _expected_form_values(self, by_field: dict) -> dict[str, str]:
        payload: dict[str, str] = {}
        self._apply_metadata_overlay(payload, by_field)
        return payload

    def _apply_metadata_overlay(self, payload: dict[str, str], by_field: dict) -> None:
        prefix = self.config.platform.doi_prefix
        for field, change in by_field.items():
            if field.startswith("title."):
                loc = field.split(".", 1)[1]
                payload[f"title[{loc}]"] = change.new
            elif field.startswith("abstract."):
                loc = field.split(".", 1)[1]
                payload[f"abstract[{loc}]"] = change.new
            elif field.startswith("keywords."):
                loc = field.split(".", 1)[1]
                payload[f"subject[{loc}]"] = change.new
            elif field.startswith("funding."):
                loc = field.split(".", 1)[1]
                payload[f"sponsor[{loc}]"] = change.new
                # На части журналов спонсор ещё и в sponsor[1][name][loc]
                payload[f"sponsor[1][name][{loc}]"] = change.new
            elif field == "udk":
                payload["UDKCode"] = change.new
            elif field == "art_type":
                payload["artType"] = change.new
            elif field == "citations":
                payload["citations"] = change.new
            elif field == "citations.ru_RU":
                payload["localeCitations[ru_RU]"] = change.new
            elif field == "doi":
                suffix = change.new
                if suffix.upper().startswith("HTTPS://DOI.ORG/"):
                    suffix = suffix.split("/", 3)[-1]
                if suffix.startswith(prefix):
                    suffix = suffix[len(prefix) :]
                # не оставлять «Не присваивать DOI»
                payload.pop("excludeDoi", None)
                payload["doiSuffix"] = suffix
            elif field.startswith("authors."):
                parts = field.split(".")
                # Служебный bind плана — не в форму OJS
                if len(parts) >= 3 and parts[2] == "platformAuthorId":
                    continue
                if len(parts) == 4:
                    _, idx, name, loc = parts
                    payload[f"authors[{idx}][{name}][{loc}]"] = change.new
                elif len(parts) == 3:
                    _, idx, name = parts
                    payload[f"authors[{idx}][{name}]"] = change.new

    def _post_and_verify(
        self,
        post_url: str,
        payload: dict[str, str],
        verify_url: str,
        object_id: str,
        fields: list[str],
        *,
        referer: str = "",
        multipart: bool = False,
        expected: dict[str, str] | None = None,
    ) -> None:
        self._assert_url_allowed(post_url)
        append_audit(
            event="post",
            object_url=post_url,
            object_id=object_id,
            fields=fields,
            result="sending",
        )
        headers = {"Referer": referer} if referer else None
        if multipart:
            status, final_url, body = self.client.request_multipart(
                post_url,
                fields=payload,
                files={},
                headers=headers,
            )
        else:
            status, final_url, body = self.client.request(
                post_url, data=payload, headers=headers
            )
        text = body.decode("utf-8", "replace")
        if status >= 400 or "signinForm" in text:
            raise WriteAbortedError(f"POST {post_url} status={status}")
        form_error = _extract_form_errors(text)
        if form_error:
            raise WriteAbortedError(
                f"saveMetadata отклонён ({', '.join(fields)}): {form_error}"
            )
        verify_html = self.client.get_text(verify_url)
        if "signinForm" in verify_html:
            raise WriteAbortedError(f"Проверка GET {verify_url}: сессия потеряна")
        if expected:
            missing: list[str] = []
            for name, want in expected.items():
                got = _input_value(verify_html, name)
                if not _values_match(got, want):
                    missing.append(f"{name}: ждали {want[:80]!r}, получили {got[:80]!r}")
            if missing:
                raise WriteAbortedError(
                    "Платформа не сохранила поля: " + "; ".join(missing[:6])
                )
        append_audit(
            event="post_verified",
            object_url=final_url,
            object_id=object_id,
            fields=fields,
            result=str(status),
        )
