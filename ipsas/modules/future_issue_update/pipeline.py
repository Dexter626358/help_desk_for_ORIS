"""Пайплайн: разбор XML, чтение платформы, сопоставление, план, решения."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from ipsas.modules.future_issue_update.audit import append_audit
from ipsas.modules.future_issue_update.config import AppConfig, load_config
from ipsas.modules.future_issue_update.matching import match_articles, pair_features, pair_score
from ipsas.modules.future_issue_update.models import (
    Article,
    ChangePlan,
    Decision,
    Issue,
    MatchCandidate,
    MatchStatus,
    _as_id,
)
from ipsas.modules.future_issue_update.pdf_parser import check_issue_pdfs
from ipsas.modules.future_issue_update.planner import build_plan
from ipsas.modules.future_issue_update.platform.reader import parse_issue_url, read_issue
from ipsas.modules.future_issue_update.snapshot import save_snapshot
from ipsas.modules.future_issue_update.xml_parser import parse_xml_issue


class PlatformHttpClient(Protocol):
    def get_text(self, url: str, encoding: str = "utf-8") -> str: ...

    def request(
        self,
        url: str,
        *,
        data: Any = None,
        method: str | None = None,
        headers: Any = None,
    ) -> tuple[int, str, bytes]: ...

    def request_multipart(
        self,
        url: str,
        *,
        fields: Any,
        files: Any,
        headers: Any = None,
    ) -> tuple[int, str, bytes]: ...


class IssuePathError(ValueError):
    """Путь к XML / папке выпуска не удалось разрешить."""


def resolve_issue_paths(
    path: Path | str,
    pdf_dir: Path | str | None = None,
) -> tuple[Path, Path]:
    """Принять папку выпуска или XML-файл. Возвращает ``(xml_file, pdf_folder)``."""
    target = Path(path).expanduser()
    if not target.exists():
        raise IssuePathError(f"Путь не найден: {target}")

    if target.is_file():
        if target.suffix.lower() != ".xml":
            raise IssuePathError(f"Ожидался XML или папка выпуска, получено: {target.name}")
        xml_file = target
        pdf_folder = Path(pdf_dir).expanduser() if pdf_dir else xml_file.parent
    else:
        xmls = sorted(target.glob("*.xml"))
        if not xmls:
            # XML может лежать во вложенной папке после распаковки ZIP
            xmls = sorted(target.rglob("*.xml"))
        if not xmls:
            raise IssuePathError(f"В папке нет XML-файла: {target}")
        preferred = [
            p
            for p in xmls
            if "phys" in p.name.casefold()
            or "fizika" in p.name.casefold()
            or "metall" in p.name.casefold()
            or "issue" in p.name.casefold()
        ]
        pool = preferred or xmls
        xml_file = max(pool, key=lambda p: p.stat().st_mtime)
        pdf_folder = Path(pdf_dir).expanduser() if pdf_dir else xml_file.parent

    if not pdf_folder.is_dir():
        raise IssuePathError(f"Каталог PDF не найден: {pdf_folder}")
    return xml_file.resolve(), pdf_folder.resolve()


@dataclass
class Job:
    job_id: str
    issue_url: str
    xml_path: str
    pdf_dir: str
    xml_issue: Issue
    platform_issue: Issue
    matches: list[MatchCandidate]
    plan: ChangePlan
    snapshot_path: str = ""
    error: str = ""
    field_overrides: dict[tuple[int, str], bool] = field(default_factory=dict)
    config: AppConfig | None = None
    auth_kind: str = "platform"


def analyze(
    issue_url: str,
    xml_path: Path | str,
    pdf_dir: Path | str | None = None,
    *,
    config: AppConfig | None = None,
    client: PlatformHttpClient,
) -> Job:
    cfg = config or load_config()
    xml_file, pdf_folder = resolve_issue_paths(xml_path, pdf_dir)

    xml_issue = parse_xml_issue(xml_file, cfg)
    journal, issue_id = parse_issue_url(issue_url)
    xml_issue.source_url = issue_url
    xml_issue.journal_path = journal
    xml_issue.platform_issue_id = issue_id
    check_issue_pdfs(xml_issue.articles, pdf_folder)

    platform_issue = read_issue(client, issue_url, cfg)

    matches = match_articles(xml_issue.articles, platform_issue.articles, cfg)
    plan = build_plan(xml_issue, platform_issue, matches, cfg)
    job = Job(
        job_id=uuid.uuid4().hex[:10],
        issue_url=issue_url,
        xml_path=str(xml_file),
        pdf_dir=str(pdf_folder),
        xml_issue=xml_issue,
        platform_issue=platform_issue,
        matches=matches,
        plan=plan,
        config=cfg,
    )
    snap = save_snapshot(xml_issue, platform_issue, matches, plan)
    job.snapshot_path = str(snap)
    append_audit(
        event="analyze",
        object_url=issue_url,
        object_id=issue_id,
        result="ok",
        extra={
            "xml_articles": len(xml_issue.articles),
            "platform_articles": len(platform_issue.articles),
        },
    )
    return job


def article_by_xml_index(issue: Issue, xml_index: int) -> Article | None:
    for article in issue.articles:
        if article.xml_index == xml_index:
            return article
    return None


def platform_article(issue: Issue, article_id: str | None) -> Article | None:
    want = _as_id(article_id)
    if not want:
        return None
    for article in issue.articles:
        if _as_id(article.platform_article_id) == want:
            return article
    return None


def _clear_link(match: MatchCandidate) -> None:
    match.platform_article_id = None
    match.manual_platform_id = None
    match.user_confirmed = False
    match.decision = Decision.AUTO
    match.status = MatchStatus.UNMATCHED
    match.score = 0.0
    match.features = []


def _job_config(job: Job) -> AppConfig:
    return job.config or load_config()


def _refresh_pair(job: Job, match: MatchCandidate) -> None:
    xml = article_by_xml_index(job.xml_issue, match.xml_index)
    plat = platform_article(job.platform_issue, match.linked_platform_id)
    if xml is None or plat is None:
        return
    cfg = _job_config(job).matching
    feats = pair_features(xml, plat, cfg)
    score = pair_score(feats, cfg)
    pages = next((f for f in feats if f.name == "pages"), None)
    if pages and pages.matched and pages.score >= 1.0:
        score = max(score, 0.93)
    match.features = feats
    match.score = round(score, 4)
    if score >= cfg.definite_threshold:
        match.status = MatchStatus.DEFINITE
    else:
        match.status = MatchStatus.PROBABLE


def apply_decision(
    job: Job,
    xml_index: int,
    decision: Decision,
    manual_platform_id: str | None = None,
    *,
    user_confirmed: bool | None = None,
) -> None:
    pid = _as_id(manual_platform_id)
    for match in job.matches:
        if match.xml_index != xml_index:
            continue
        if decision == Decision.MANUAL:
            if not pid:
                break
            for other in job.matches:
                if other.xml_index == xml_index:
                    continue
                if other.linked_platform_id == pid:
                    _clear_link(other)
            match.decision = Decision.MANUAL
            match.manual_platform_id = pid
            match.platform_article_id = pid
            _refresh_pair(job, match)
            match.user_confirmed = True
        elif decision == Decision.EXCLUDE:
            match.decision = Decision.EXCLUDE
            match.user_confirmed = False
        elif decision == Decision.CONFIRM:
            if match.linked_platform_id:
                match.decision = Decision.CONFIRM
                match.user_confirmed = True
            else:
                match.user_confirmed = False
        elif decision == Decision.AUTO:
            match.decision = Decision.AUTO
            match.user_confirmed = False
        elif decision == Decision.REJECT:
            _clear_link(match)
        if user_confirmed is False:
            match.user_confirmed = False
        if match.user_confirmed and not match.linked_platform_id:
            match.user_confirmed = False
        break
    rebuild_plan(job)


def exclude_unconfirmed(job: Job) -> int:
    excluded = 0
    for match in job.matches:
        if match.decision == Decision.EXCLUDE:
            continue
        if match.user_confirmed and match.linked_platform_id:
            continue
        match.decision = Decision.EXCLUDE
        match.user_confirmed = False
        excluded += 1
    if excluded:
        rebuild_plan(job)
    return excluded


def confirm_all_definite(job: Job) -> int:
    confirmed = 0
    for match in job.matches:
        if match.decision == Decision.EXCLUDE:
            continue
        if match.status != MatchStatus.DEFINITE or not match.linked_platform_id:
            continue
        if match.user_confirmed:
            continue
        match.user_confirmed = True
        if match.decision == Decision.AUTO:
            match.decision = Decision.CONFIRM
        confirmed += 1
    if confirmed:
        rebuild_plan(job)
    return confirmed


def toggle_field(job: Job, xml_index: int, field: str, enabled: bool) -> None:
    job.field_overrides[(xml_index, field)] = enabled
    rebuild_plan(job)


def toggle_pdf(job: Job, xml_index: int, enabled: bool) -> None:
    toggle_field(job, xml_index, "pdf", enabled)


def rebuild_plan(job: Job, config: AppConfig | None = None) -> None:
    job.plan = build_plan(
        job.xml_issue,
        job.platform_issue,
        job.matches,
        config or _job_config(job),
        field_overrides=job.field_overrides,
    )
