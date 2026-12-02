"""Конфиг плагина обновления будущего выпуска (встроенные дефолты)."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class UrlTemplates:
    login: str = "/index/login"
    sign_in: str = "/index/login/signIn"
    issue_toc: str = "/{journal}/editor/issueToc/{issue_id}"
    issue_data: str = "/{journal}/editor/issueData/{issue_id}"
    issue_view: str = "/{journal}/issue/view/{issue_id}"
    issue_galleys: str = "/{journal}/editor/issueGalleys/{issue_id}"
    submission: str = "/{journal}/editor/submission/{article_id}"
    view_metadata: str = "/{journal}/editor/viewMetadata/{article_id}"
    submission_editing: str = "/{journal}/editor/submissionEditing/{article_id}"
    edit_author: str = (
        "/{journal}/editor/editMetadata/{article_id}"
        "?type=author&id={author_id}&index={index}"
    )
    save_metadata: str = "/{journal}/editor/saveMetadata"
    edit_metadata_save: str = "/{journal}/editor/editMetadataSave"
    edit_issue: str = "/{journal}/editor/editIssue/{issue_id}"
    update_issue_toc: str = "/{journal}/editor/updateIssueToc/{issue_id}"
    update_scheduling: str = "/{journal}/editor/updateScheduling/{article_id}"
    update_section: str = "/{journal}/editor/updateSection/{article_id}"
    upload_layout_file: str = "/{journal}/editor/uploadLayoutFile"
    invisible_galley: str = (
        "/{journal}/editor/invisibleGalley"
        "?invisible=1&articleId={article_id}&galleyId={galley_id}"
    )


@dataclass
class MatchingConfig:
    definite_threshold: float = 0.92
    probable_threshold: float = 0.70
    conflict_delta: float = 0.12
    weights: dict[str, float] = field(
        default_factory=lambda: {
            "doi": 1.00,
            "pages": 0.28,
            "title": 0.32,
            "authors": 0.18,
            "author_count": 0.06,
            "section": 0.06,
            "sequence": 0.05,
        }
    )


@dataclass
class SafetyConfig:
    allow_write: bool = False
    allow_clear_empty: bool = False
    stop_on_error: bool = True
    apply_authors: bool = True


@dataclass
class FieldConfig:
    default_enabled: list[str] = field(
        default_factory=lambda: [
            "title",
            "abstract",
            "keywords",
            "pages",
            "doi",
            "udk",
            "art_type",
            "date_received",
            "date_accepted",
            "citations",
            "funding",
            "authors",
        ]
    )
    default_disabled: list[str] = field(
        default_factory=lambda: ["section", "date_published", "language", "pdf"]
    )


@dataclass
class PlatformConfig:
    base_url: str = "https://journals.rcsi.science"
    generator: str = "Платформа научных журналов 2.4.9.3"
    locales_xml_to_ojs: dict[str, str] = field(
        default_factory=lambda: {"RUS": "ru_RU", "ENG": "en_US", "UNK": "en_US"}
    )
    default_locale: str = "ru_RU"
    secondary_locale: str = "en_US"
    doi_prefix: str = "10.7868/"
    urls: UrlTemplates = field(default_factory=UrlTemplates)
    forbidden_paths: list[str] = field(
        default_factory=lambda: [
            "/editor/createIssue",
            "/editor/publishIssue",
            "/editor/recordDecision",
            "/editor/uploadReviewVersion",
            "/editor/uploadIssueGalley",
            "/editor/uploadCopyeditVersion",
            "/author/submit",
        ]
    )
    forbidden_fields: list[str] = field(
        default_factory=lambda: [
            "remove",
            "delAuthor",
            "deletedAuthors",
            "addFund",
            "excludeDoi",
            "excludeEdn",
            "clearIssueObjects_doi",
            "excludeIssueObjects_doi",
            "clearIssueObjects_edn",
            "excludeIssueObjects_edn",
        ]
    )


@dataclass
class AppConfig:
    platform: PlatformConfig = field(default_factory=PlatformConfig)
    safety: SafetyConfig = field(default_factory=SafetyConfig)
    matching: MatchingConfig = field(default_factory=MatchingConfig)
    fields: FieldConfig = field(default_factory=FieldConfig)
    source_path: Path | None = None

    def format_url(self, template: str, **kwargs: str) -> str:
        path = template.format(**kwargs)
        if path.startswith("http"):
            return path
        return self.platform.base_url.rstrip("/") + "/" + path.lstrip("/")


def load_config(
    *,
    base_url: str | None = None,
    allow_write: bool | None = None,
) -> AppConfig:
    """Вернуть конфиг с опциональной подменой base_url / allow_write."""
    cfg = AppConfig()
    if base_url:
        cfg.platform.base_url = base_url.rstrip("/")
    if allow_write is not None:
        cfg.safety.allow_write = bool(allow_write)
    return cfg
