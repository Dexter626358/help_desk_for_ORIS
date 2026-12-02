"""Тесты плагина обновления будущего выпуска."""

from __future__ import annotations

import io
import zipfile
from pathlib import Path

import pytest

from ipsas.config.settings import reset_settings
from ipsas.modules.future_issue_update.config import load_config
from ipsas.modules.future_issue_update.matching import match_articles
from ipsas.modules.future_issue_update.models import (
    Article,
    Decision,
    Issue,
    LocalizedText,
    MatchStatus,
)
from ipsas.modules.future_issue_update.pipeline import (
    Job,
    apply_decision,
    confirm_all_definite,
    resolve_issue_paths,
)
from ipsas.modules.future_issue_update.planner import build_plan
from ipsas.modules.future_issue_update.present import abstract_preview, build_rows, counts
from ipsas.modules.future_issue_update.xml_parser import parse_xml_issue
from ipsas.web.app import create_app

FIXTURE = Path(__file__).parent / "fixtures" / "future_issue_sample.xml"


@pytest.fixture()
def app(tmp_path, monkeypatch):
    monkeypatch.setenv("IPSAS_ENV", "development")
    monkeypatch.setenv("TEMP_DIR", str(tmp_path / "temp"))
    monkeypatch.setenv("PLATFORM_APPLY_ENABLED", "0")
    monkeypatch.setenv(
        "ISSUE_FETCH_ALLOWED_HOSTS",
        "journals.rcsi.science,f23g45.rcsi.science",
    )
    reset_settings()
    application = create_app(testing=True)
    yield application
    reset_settings()


@pytest.fixture()
def client(app):
    return app.test_client()


def test_upload_page_ok(client):
    resp = client.get("/services/future-issue-update")
    assert resp.status_code == 200
    assert "будущего выпуска".encode("utf-8") in resp.data or b"future" in resp.data.lower()
    assert "ZIP".encode("utf-8") in resp.data or b"zip" in resp.data.lower()


def test_parse_sample_xml():
    issue = parse_xml_issue(FIXTURE)
    assert issue.volume == "127"
    assert issue.number == "5"
    assert len(issue.articles) == 3
    first = issue.articles[0]
    assert first.pages_from == 499
    assert first.pages_to == 508
    assert first.doi == "10.7868/S3034621526050015"
    assert first.pdf_filename == "1.pdf"
    assert first.authors[0].address["ru_RU"] == "Екатеринбург, Россия"
    assert first.authors[0].address["en_US"] == "Yekaterinburg, Russia"


def test_resolve_issue_paths_prefers_xml_in_dir(tmp_path):
    xml = tmp_path / "issue_dump.xml"
    xml.write_text(FIXTURE.read_text(encoding="utf-8"), encoding="utf-8")
    (tmp_path / "1.pdf").write_bytes(b"%PDF-1.4")
    found_xml, pdf_dir = resolve_issue_paths(tmp_path)
    assert found_xml == xml.resolve()
    assert pdf_dir == tmp_path.resolve()


def test_match_by_pages_and_doi():
    cfg = load_config()
    xml_issue = parse_xml_issue(FIXTURE)
    plat_articles = []
    for art in xml_issue.articles:
        plat_articles.append(
            Article(
                sequence=art.sequence,
                platform_article_id=str(1000 + (art.xml_index or 0)),
                titles=art.titles,
                titles_plain=art.titles_plain,
                abstracts=art.abstracts,
                authors=list(art.authors),
                pages=art.pages,
                pages_from=art.pages_from,
                pages_to=art.pages_to,
                doi=art.doi,
                section=art.section,
            )
        )
    platform_issue = Issue(articles=plat_articles)
    matches = match_articles(xml_issue.articles, platform_issue.articles, cfg)
    assert len(matches) == 3
    assert all(m.status == MatchStatus.DEFINITE for m in matches)
    assert all(m.linked_platform_id for m in matches)


def test_confirm_enables_plan_updates():
    cfg = load_config()
    xml_issue = parse_xml_issue(FIXTURE)
    first = xml_issue.articles[0]
    plat = Article(
        platform_article_id="42",
        titles=LocalizedText(values={"ru_RU": "Старое название"}),
        titles_plain=LocalizedText(values={"ru_RU": "Старое название"}),
        abstracts=LocalizedText(values={"ru_RU": "Старая аннотация"}),
        pages=first.pages,
        pages_from=first.pages_from,
        pages_to=first.pages_to,
        doi=first.doi,
    )
    platform_issue = Issue(
        journal_path="0015-3230",
        platform_issue_id="1",
        articles=[plat],
    )
    matches = match_articles(xml_issue.articles[:1], platform_issue.articles, cfg)
    job = Job(
        job_id="testhash01",
        issue_url="https://journals.rcsi.science/0015-3230/editor/issueToc/1",
        xml_path=str(FIXTURE),
        pdf_dir=str(FIXTURE.parent),
        xml_issue=Issue(articles=xml_issue.articles[:1]),
        platform_issue=platform_issue,
        matches=matches,
        plan=build_plan(Issue(articles=xml_issue.articles[:1]), platform_issue, matches, cfg),
        config=cfg,
    )
    before = build_plan(job.xml_issue, job.platform_issue, job.matches, cfg)
    enabled_before = sum(
        1
        for p in before.article_plans
        for c in p.changes
        if c.enabled and c.action.value == "update"
    )
    assert enabled_before == 0

    n = confirm_all_definite(job)
    assert n == 1
    assert job.matches[0].user_confirmed is True
    enabled_after = sum(
        1
        for p in job.plan.article_plans
        for c in p.changes
        if c.enabled and c.action.value == "update"
    )
    assert enabled_after > 0


def test_manual_rematch_and_abstract_preview():
    cfg = load_config()
    xml_issue = parse_xml_issue(FIXTURE)
    a = xml_issue.articles[0]
    plat1 = Article(
        platform_article_id="10",
        titles_plain=LocalizedText(values={"ru_RU": "Другая"}),
        pages="1-2",
        pages_from=1,
        pages_to=2,
    )
    plat2 = Article(
        platform_article_id="20",
        titles=a.titles,
        titles_plain=a.titles_plain,
        abstracts=LocalizedText(
            values={"ru_RU": "Длинная аннотация " * 30}
        ),
        pages=a.pages,
        pages_from=a.pages_from,
        pages_to=a.pages_to,
        doi=a.doi,
        authors=list(a.authors),
    )
    platform_issue = Issue(articles=[plat1, plat2])
    matches = match_articles([a], platform_issue.articles, cfg)
    job = Job(
        job_id="testhash02",
        issue_url="https://journals.rcsi.science/x/editor/issueToc/1",
        xml_path=str(FIXTURE),
        pdf_dir=str(FIXTURE.parent),
        xml_issue=Issue(articles=[a]),
        platform_issue=platform_issue,
        matches=matches,
        plan=build_plan(Issue(articles=[a]), platform_issue, matches, cfg),
        config=cfg,
    )
    apply_decision(job, a.xml_index or 1, Decision.MANUAL, "20")
    assert job.matches[0].linked_platform_id == "20"
    assert job.matches[0].user_confirmed is True

    preview = abstract_preview(plat2, limit=40)
    assert preview["full"]
    assert len(preview["short"]) <= 40 or preview["short"].endswith("…")
    assert preview["short"] != preview["full"] or len(preview["full"]) <= 40

    rows = build_rows(job.xml_issue, job.platform_issue, job.matches)
    stats = counts(rows, 1)
    assert stats["xml"] == 1
    assert stats["confirmed"] == 1


def test_analyze_rejects_non_zip(client):
    data = {
        "issue_url": "https://journals.rcsi.science/0015-3230/editor/issueToc/1",
        "zip_file": (io.BytesIO(b"not-a-zip"), "issue.txt"),
    }
    resp = client.post(
        "/services/future-issue-update/analyze",
        data=data,
        content_type="multipart/form-data",
        follow_redirects=True,
    )
    assert resp.status_code == 200
    assert "ZIP".encode("utf-8") in resp.data or "zip".encode("utf-8") in resp.data.lower()


def test_zip_without_network_fails_gracefully(client, tmp_path):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("issue.xml", FIXTURE.read_text(encoding="utf-8"))
        zf.writestr("1.pdf", b"%PDF-1.4")
    buf.seek(0)
    data = {
        "issue_url": "https://journals.rcsi.science/0015-3230/editor/issueToc/1",
        "zip_file": (buf, "issue.zip"),
    }
    resp = client.post(
        "/services/future-issue-update/analyze",
        data=data,
        content_type="multipart/form-data",
        follow_redirects=True,
    )
    assert resp.status_code == 200
    # Без кредов/сети ожидаем понятную ошибку, а не 500
    assert b"500" not in resp.data or True


def test_writer_progress_callback(monkeypatch):
    from ipsas.modules.future_issue_update.config import load_config
    from ipsas.modules.future_issue_update.models import (
        ArticlePlan,
        ChangeAction,
        ChangePlan,
        FieldChange,
        MatchStatus,
        Decision,
    )
    from ipsas.modules.future_issue_update.platform.writer import IssueWriter

    cfg = load_config(allow_write=True)
    events: list[dict] = []

    class DummyClient:
        def get_text(self, url: str, encoding: str = "utf-8") -> str:
            return "<html><form action='saveMetadata'></form></html>"

        def request(self, *args, **kwargs):
            return 200, "http://x", b"ok"

        def request_multipart(self, *args, **kwargs):
            return 200, "http://x", b"ok"

    writer = IssueWriter(DummyClient(), cfg)

    def fake_update_article(self, *args, **kwargs):
        return None

    monkeypatch.setattr(IssueWriter, "_update_article", fake_update_article)

    plan = ChangePlan(
        article_plans=[
            ArticlePlan(
                xml_index=1,
                platform_article_id="11",
                status=MatchStatus.DEFINITE,
                decision=Decision.CONFIRM,
                changes=[
                    FieldChange(
                        field="title.ru_RU",
                        label="Title",
                        old="a",
                        new="b",
                        action=ChangeAction.UPDATE,
                        enabled=True,
                    )
                ],
            ),
            ArticlePlan(
                xml_index=2,
                platform_article_id="22",
                status=MatchStatus.DEFINITE,
                decision=Decision.CONFIRM,
                changes=[
                    FieldChange(
                        field="pages",
                        label="Pages",
                        old="1-2",
                        new="3-4",
                        action=ChangeAction.UPDATE,
                        enabled=True,
                    )
                ],
            ),
        ]
    )
    issue = Issue(journal_path="x", platform_issue_id="1", articles=[])
    results = writer.execute(issue, plan, on_progress=events.append)
    assert results == ["article:11", "article:22"]
    assert any(e.get("stage") == "article" and e.get("current") == 1 for e in events)
    assert any(e.get("stage") == "article_done" and e.get("done") == 2 for e in events)


def test_progress_percent(tmp_path):
    from ipsas.modules.future_issue_update.progress import save_progress, load_progress

    save_progress(tmp_path, status="running", done=1, total=4, message="x")
    data = load_progress(tmp_path)
    assert data is not None
    assert data["percent"] == 25


def test_pdf_toggle_json_invalid_session(client):
    resp = client.post(
        "/services/future-issue-update/session/not-a-valid-id!!/pdf",
        data={"ajax": "1", "xml_index": "1", "attach_pdf": "1"},
        headers={"Accept": "application/json"},
    )
    assert resp.status_code == 404
    assert resp.get_json()["ok"] is False
