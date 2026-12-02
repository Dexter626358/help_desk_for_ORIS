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
from ipsas.modules.future_issue_update.config import AppConfig
from ipsas.modules.future_issue_update.models import ArticlePlan, ChangeAction, ChangePlan, Issue
from html import unescape

from ipsas.modules.future_issue_update.normalize import (
    comparable_rich_text,
    has_inline_markup,
    split_keywords,
    strip_html,
)

if TYPE_CHECKING:
    from ipsas.modules.future_issue_update.pipeline import PlatformHttpClient

logger = logging.getLogger(__name__)

_GALLEY_ID_RE = re.compile(r"galleyId=(\d+)", re.I)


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


def _is_author_content_field(name: str) -> bool:
    if not name.startswith("authors["):
        return False
    return "[authorId]" not in name and "[seq]" not in name


def _with_metadata_flags(payload: dict[str, str], *, add_author: bool = False) -> dict[str, str]:
    """Hidden flags from viewMetadata; skipped by collect_form_fields on purpose."""
    clean = {k: v for k, v in payload.items() if not _is_author_content_field(k)}
    clean["addAuthor"] = "1" if add_author else "0"
    clean["delAuthor"] = "0"
    clean["delAuthorIndex"] = clean.get("delAuthorIndex") or ""
    clean["deletedAuthors"] = clean.get("deletedAuthors") or ""
    clean["deletedFunds"] = clean.get("deletedFunds") or ""
    clean["deletedFund"] = clean.get("deletedFund") or ""
    clean["moveAuthor"] = clean.get("moveAuthor") or "0"
    clean["changeLanguage"] = clean.get("changeLanguage") or "0"
    return clean


def _values_match(got: str, expected: str) -> bool:
    if comparable_rich_text(got) == comparable_rich_text(expected):
        return True
    if has_inline_markup(expected):
        return False
    left = strip_html(got).strip()
    right = strip_html(expected).strip()
    if left == right:
        return True
    if right and right in left:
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
        if meta_fields or "authors.create" in by_field:
            get_url = cfg.format_url(
                cfg.platform.urls.view_metadata, journal=journal, article_id=article_id
            )
            post_url = cfg.format_url(cfg.platform.urls.save_metadata, journal=journal)
            create = by_field.get("authors.create")
            if create and create.new.isdigit() and (create.old or "0").isdigit():
                n_add = max(0, int(create.new) - int(create.old or 0))
                if n_add:
                    self._add_platform_authors(journal, article_id, n_add)
            html = self.client.get_text(get_url)
            payload = _with_metadata_flags(collect_form_fields(html, "saveMetadata"))
            payload["articleId"] = article_id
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

        if any(f.startswith("authors.") and f != "authors.create" for f in author_fields):
            self._update_authors(journal, article_id, by_field)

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

    def _add_platform_authors(self, journal: str, article_id: str, count: int) -> None:
        """Create empty author slots via saveMetadata addAuthor=1, one at a time."""
        cfg = self.config
        get_url = cfg.format_url(
            cfg.platform.urls.view_metadata, journal=journal, article_id=article_id
        )
        post_url = cfg.format_url(cfg.platform.urls.save_metadata, journal=journal)
        for _ in range(count):
            html = self.client.get_text(get_url)
            payload = _with_metadata_flags(
                collect_form_fields(html, "saveMetadata"), add_author=True
            )
            payload["articleId"] = article_id
            payload.pop("delAuthorIndex", None)
            self._post_and_verify(
                post_url,
                payload,
                get_url,
                article_id,
                ["addAuthor"],
                referer=get_url,
                multipart=False,
            )

    def _update_authors(self, journal: str, article_id: str, by_field: dict) -> None:
        """Authors are edited in the AJAX modal POST editMetadataSave, not saveMetadata.

        The modal uses authors[{index}][...] — the same slot as on viewMetadata, not always [0].
        """
        cfg = self.config
        meta_url = cfg.format_url(
            cfg.platform.urls.view_metadata, journal=journal, article_id=article_id
        )
        html = self.client.get_text(meta_url)
        author_ids = _author_ids_from_metadata(html)
        indexes = sorted(
            {
                int(key.split(".")[1])
                for key in by_field
                if key.startswith("authors.")
                and key != "authors.create"
                and key.split(".")[1].isdigit()
            }
        )
        for idx in indexes:
            if idx >= len(author_ids) or not author_ids[idx]:
                raise WriteAbortedError(
                    f"Нет authorId для слота {idx} статьи {article_id}"
                )
            get_url = cfg.format_url(
                cfg.platform.urls.edit_author,
                journal=journal,
                article_id=article_id,
                author_id=author_ids[idx],
                index=str(idx),
            )
            post_url = cfg.format_url(cfg.platform.urls.edit_metadata_save, journal=journal)
            form_html = self.client.get_text(get_url)
            payload = collect_form_fields(form_html, "editMetadataSave")
            payload["type"] = "author"
            payload["articleId"] = article_id
            payload["authorId"] = author_ids[idx]
            payload["authorIndex"] = str(idx)
            prefix = f"authors.{idx}."
            overlay = {
                key: change
                for key, change in by_field.items()
                if key.startswith(prefix)
            }
            self._apply_metadata_overlay(payload, overlay)
            expected = self._expected_form_values(overlay)
            self._post_author_save(
                post_url, payload, get_url, article_id, idx, expected=expected
            )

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
                payload["doiSuffix"] = suffix
            elif field.startswith("authors."):
                parts = field.split(".")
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
