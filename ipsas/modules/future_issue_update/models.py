"""Canonical data model shared by XML, platform, matching and planner."""

from __future__ import annotations

from dataclasses import dataclass, field, asdict
from enum import Enum
from typing import Any


def _as_id(value: str | int | None) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


class MatchStatus(str, Enum):
    DEFINITE = "definite"
    PROBABLE = "probable"
    CONFLICT = "conflict"
    UNMATCHED = "unmatched"


class Decision(str, Enum):
    AUTO = "auto"
    CONFIRM = "confirm"
    REJECT = "reject"
    MANUAL = "manual"
    EXCLUDE = "exclude"


class ChangeAction(str, Enum):
    UPDATE = "update"
    KEEP = "keep"
    SKIP_MISSING_IN_XML = "skip_missing_in_xml"
    CLEAR_IF_ALLOWED = "clear_if_allowed"


@dataclass
class LocalizedText:
    values: dict[str, str] = field(default_factory=dict)

    def get(self, lang: str, default: str = "") -> str:
        return self.values.get(lang, default)

    def any(self) -> str:
        for key in ("ru_RU", "RUS", "en_US", "ENG"):
            if self.values.get(key):
                return self.values[key]
        for value in self.values.values():
            if value:
                return value
        return ""

    def is_empty(self) -> bool:
        return not any(v.strip() for v in self.values.values() if v)


@dataclass
class Author:
    seq: int = 0
    surnames: dict[str, str] = field(default_factory=dict)
    initials: dict[str, str] = field(default_factory=dict)
    given: dict[str, str] = field(default_factory=dict)
    middle: dict[str, str] = field(default_factory=dict)
    affiliation: dict[str, str] = field(default_factory=dict)
    address: dict[str, str] = field(default_factory=dict)
    other_info: dict[str, str] = field(default_factory=dict)
    email: str = ""
    orcid: str = ""
    platform_author_id: str | None = None

    def surname(self, lang: str | None = None) -> str:
        if lang and self.surnames.get(lang):
            return self.surnames[lang]
        return next((v for v in self.surnames.values() if v), "")


@dataclass
class PdfCheck:
    filename: str
    exists: bool = False
    page_count: int | None = None
    expected_pages: int | None = None
    first_page_text: str = ""
    warning: str = ""


@dataclass
class Article:
    xml_index: int | None = None
    sequence: int = 0
    platform_article_id: str | None = None
    platform_toc_id: str | None = None
    platform_section_id: str | None = None
    titles: LocalizedText = field(default_factory=LocalizedText)
    titles_plain: LocalizedText = field(default_factory=LocalizedText)
    abstracts: LocalizedText = field(default_factory=LocalizedText)
    keywords: dict[str, list[str]] = field(default_factory=dict)
    authors: list[Author] = field(default_factory=list)
    pages: str = ""
    pages_from: int | None = None
    pages_to: int | None = None
    doi: str = ""
    udk: str = ""
    art_type: str = ""
    section: str = ""
    language: str = ""
    date_received: str = ""
    date_accepted: str = ""
    date_published: str = ""
    citations: str = ""
    citations_ru: str = ""
    funding: LocalizedText = field(default_factory=LocalizedText)
    pdf_filename: str = ""
    galley_filenames: list[str] = field(default_factory=list)
    pdf_check: PdfCheck | None = None
    source: str = ""

    @property
    def display_title(self) -> str:
        return self.titles_plain.any() or self.titles.any() or f"#{self.sequence}"

    @property
    def author_surnames(self) -> list[str]:
        return [a.surname() for a in self.authors if a.surname()]


@dataclass
class Issue:
    source_url: str = ""
    journal_path: str = ""
    platform_issue_id: str | None = None
    issn: str = ""
    eissn: str = ""
    title: str = ""
    volume: str = ""
    number: str = ""
    year: str = ""
    pages: str = ""
    date: str = ""
    section_titles: list[str] = field(default_factory=list)
    articles: list[Article] = field(default_factory=list)
    source: str = ""


@dataclass
class FeatureResult:
    name: str
    score: float
    matched: bool
    detail: str = ""


@dataclass
class MatchCandidate:
    xml_index: int
    platform_article_id: str | None
    score: float
    status: MatchStatus
    features: list[FeatureResult] = field(default_factory=list)
    decision: Decision = Decision.AUTO
    manual_platform_id: str | None = None
    user_confirmed: bool = False

    @property
    def linked_platform_id(self) -> str | None:
        """Paired platform article, independent of user confirmation."""
        if self.decision == Decision.MANUAL:
            return _as_id(self.manual_platform_id) or _as_id(self.platform_article_id)
        return _as_id(self.platform_article_id)

    @property
    def effective_platform_id(self) -> str | None:
        """Platform id used for updates; excluded rows are not updated."""
        if self.decision == Decision.EXCLUDE:
            return None
        return self.linked_platform_id

    @property
    def will_update(self) -> bool:
        if self.decision == Decision.EXCLUDE:
            return False
        return bool(self.linked_platform_id and self.user_confirmed)

    @property
    def needs_resolution(self) -> bool:
        """Unmatched, probable or conflict pairs that block applying updates."""
        if self.decision == Decision.EXCLUDE:
            return False
        if not self.linked_platform_id:
            return True
        if self.status in {MatchStatus.PROBABLE, MatchStatus.CONFLICT} and not self.user_confirmed:
            return True
        return False

    @property
    def hits(self) -> list[str]:
        return [f"{f.name}: {f.detail}" for f in self.features if f.matched]

    @property
    def diffs(self) -> list[str]:
        return [f"{f.name}: {f.detail}" for f in self.features if not f.matched]


@dataclass
class FieldChange:
    field: str
    label: str
    old: str
    new: str
    action: ChangeAction
    enabled: bool = True
    locale: str | None = None


@dataclass
class ArticlePlan:
    xml_index: int
    platform_article_id: str | None
    status: MatchStatus
    decision: Decision
    changes: list[FieldChange] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)


@dataclass
class PlannedRequest:
    method: str
    url_template: str
    object_id: str
    fields: list[str]
    purpose: str


@dataclass
class ChangePlan:
    issue_changes: list[FieldChange] = field(default_factory=list)
    article_plans: list[ArticlePlan] = field(default_factory=list)
    unmatched_xml: list[int] = field(default_factory=list)
    unmatched_platform: list[str] = field(default_factory=list)
    planned_requests: list[PlannedRequest] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)


def to_jsonable(obj: Any) -> Any:
    if hasattr(obj, "__dataclass_fields__"):
        data = asdict(obj)
        return {k: to_jsonable(v) for k, v in data.items()}
    if isinstance(obj, Enum):
        return obj.value
    if isinstance(obj, list):
        return [to_jsonable(v) for v in obj]
    if isinstance(obj, dict):
        return {str(k): to_jsonable(v) for k, v in obj.items()}
    return obj
