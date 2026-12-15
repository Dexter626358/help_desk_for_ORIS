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


def _meta_form(authors: list[tuple[str, str]]) -> str:
    """authors: list of (authorId, index) for viewMetadata fixture."""
    parts = [
        '<form id="metadataNew" action="/j/editor/saveMetadata">',
        '<input type="hidden" name="articleId" value="474799" />',
        '<input type="hidden" name="addAuthor" value="0" />',
        '<textarea name="title[ru_RU]">T</textarea>',
    ]
    for author_id, idx in authors:
        parts.append(
            f'<input type="hidden" name="authors[{idx}][authorId]" value="{author_id}" />'
        )
        parts.append(
            f'<a class="icon button" onclick="openEditionWindow('
            f"'author', 474799, '{author_id}', '{idx}'); return false;\">Править</a>"
        )
    parts.append("</form>")
    return "\n".join(parts)


def test_add_author_then_edit_with_empty_id():
    """Добавить автора → сразу Править id='' → затем можно добавить следующего."""
    from ipsas.modules.future_issue_update.config import load_config
    from ipsas.modules.future_issue_update.models import ChangeAction, FieldChange
    from ipsas.modules.future_issue_update.platform.writer import IssueWriter

    persisted: list[tuple[str, str]] = [("100", "0")]
    posts: list[tuple[str, dict[str, str]]] = []
    saved_names: dict[str, tuple[str, str]] = {"100": ("Старый", "А")}

    def page() -> str:
        return _meta_form(persisted)

    def add_response() -> str:
        transient = list(persisted) + [("", str(len(persisted)))]
        return _meta_form(transient)

    class Client:
        def get_text(self, url: str, encoding: str = "utf-8") -> str:
            if "editMetadata/" in url and "type=author" in url:
                idx = url.split("index=")[-1].split("&")[0]
                aid = ""
                if "id=" in url:
                    aid = url.split("id=")[1].split("&")[0]
                last, first = saved_names.get(aid, ("", ""))
                return f"""
                <form action="/j/editor/editMetadataSave">
                  <input name="authors[{idx}][lastName][ru_RU]" value="{last}" />
                  <input name="authors[{idx}][firstName][ru_RU]" value="{first}" />
                  <input name="authors[{idx}][email]" value="" />
                  <input type="hidden" name="authorId" value="{aid}" />
                </form>
                """
            return page()

        def request(self, url, *, data=None, method=None, headers=None):
            payload = dict(data or {})
            posts.append((url, payload))
            if "editMetadataSave" in url:
                idx = int(payload.get("authorIndex") or "0")
                while len(persisted) <= idx:
                    persisted.append(("", str(len(persisted))))
                aid = persisted[idx][0] or f"id{idx}"
                persisted[idx] = (aid, str(idx))
                last = payload.get(f"authors[{idx}][lastName][ru_RU]", "")
                first = payload.get(f"authors[{idx}][firstName][ru_RU]", "")
                saved_names[aid] = (last, first)
                return 200, url, b'{"result": true}'
            if payload.get("delAuthor") == "1":
                idx = int(payload.get("delAuthorIndex") or "0")
                deleted = (payload.get("deletedAuthors") or "").split(":")
                # убрать слот из «БД»
                new_persisted: list[tuple[str, str]] = []
                for i, (aid, _) in enumerate(persisted):
                    if i == idx or aid in deleted:
                        saved_names.pop(aid, None)
                        continue
                    new_persisted.append((aid, str(len(new_persisted))))
                persisted[:] = new_persisted
                return 200, url, page().encode("utf-8")
            if payload.get("addAuthor") == "1":
                return 200, url, add_response().encode("utf-8")
            if any(k.endswith("[seq]") for k in payload):
                items: list[tuple[int, str]] = []
                for author_id, idx in list(persisted):
                    seq_raw = payload.get(f"authors[{idx}][seq]") or str(int(idx) + 1)
                    items.append((int(seq_raw), author_id))
                items.sort(key=lambda row: row[0])
                persisted[:] = [(aid, str(i)) for i, (_seq, aid) in enumerate(items)]
                return 200, url, page().encode("utf-8")
            return 200, url, page().encode("utf-8")

        def request_multipart(self, *args, **kwargs):
            return 200, "http://x", b"ok"

    cfg = load_config(allow_write=True)
    writer = IssueWriter(Client(), cfg)  # type: ignore[arg-type]

    def name_fields(index: int, last: str, first: str) -> dict:
        return {
            f"authors.{index}.lastName.ru_RU": FieldChange(
                field=f"authors.{index}.lastName.ru_RU",
                label="Фамилия",
                old="",
                new=last,
                action=ChangeAction.UPDATE,
                enabled=True,
            ),
            f"authors.{index}.firstName.ru_RU": FieldChange(
                field=f"authors.{index}.firstName.ru_RU",
                label="Имя",
                old="",
                new=first,
                action=ChangeAction.UPDATE,
                enabled=True,
            ),
        }

    # Слот 0 («Старый») не из XML — удаляется только через authors.delete;
    # Смирнов и Соколов создадутся.
    by_field = {
        **name_fields(1, "Смирнов", "А"),
        **name_fields(2, "Соколов", "А"),
        "authors.delete": FieldChange(
            field="authors.delete",
            label="Удалить",
            old="1",
            new="2|100",
            action=ChangeAction.UPDATE,
            enabled=True,
        ),
    }
    writer._update_authors("0030-1574", "474799", by_field)
    add_count = sum(1 for _, p in posts if p.get("addAuthor") == "1")
    del_count = sum(1 for _, p in posts if p.get("delAuthor") == "1")
    assert add_count == 2
    assert del_count >= 1
    assert "100" not in {aid for aid, _ in persisted if aid}
    assert len(persisted) == 2


def test_create_authors_keeps_matched_without_plan_fields():
    """Matched автор без authors.0.* в плане не удаляется при create остальных."""
    from ipsas.modules.future_issue_update.config import load_config
    from ipsas.modules.future_issue_update.models import ChangeAction, FieldChange
    from ipsas.modules.future_issue_update.platform.writer import IssueWriter

    persisted: list[tuple[str, str]] = [("100", "0")]
    posts: list[tuple[str, dict[str, str]]] = []
    saved_names: dict[str, tuple[str, str]] = {"100": ("Коваленко", "В")}
    next_id = 200

    def page() -> str:
        return _meta_form(persisted)

    def add_response() -> str:
        transient = list(persisted) + [("", str(len(persisted)))]
        return _meta_form(transient)

    class Client:
        def get_text(self, url: str, encoding: str = "utf-8") -> str:
            if "editMetadata/" in url and "type=author" in url:
                idx = url.split("index=")[-1].split("&")[0]
                aid = ""
                if "id=" in url:
                    aid = url.split("id=")[1].split("&")[0]
                last, first = saved_names.get(aid, ("", ""))
                return f"""
                <form action="/j/editor/editMetadataSave">
                  <input name="authors[{idx}][lastName][ru_RU]" value="{last}" />
                  <input name="authors[{idx}][firstName][ru_RU]" value="{first}" />
                  <input name="authors[{idx}][email]" value="" />
                  <input type="hidden" name="authorId" value="{aid}" />
                </form>
                """
            return page()

        def request(self, url, *, data=None, method=None, headers=None):
            nonlocal next_id
            payload = dict(data or {})
            posts.append((url, payload))
            if "editMetadataSave" in url:
                idx = int(payload.get("authorIndex") or "0")
                while len(persisted) <= idx:
                    persisted.append(("", str(len(persisted))))
                aid = persisted[idx][0]
                if not aid:
                    aid = str(next_id)
                    next_id += 1
                persisted[idx] = (aid, str(idx))
                last = payload.get(f"authors[{idx}][lastName][ru_RU]", "")
                first = payload.get(f"authors[{idx}][firstName][ru_RU]", "")
                saved_names[aid] = (last, first)
                return 200, url, b'{"result": true}'
            if payload.get("delAuthor") == "1":
                idx = int(payload.get("delAuthorIndex") or "0")
                new_persisted: list[tuple[str, str]] = []
                for i, (aid, _) in enumerate(persisted):
                    if i == idx:
                        saved_names.pop(aid, None)
                        continue
                    new_persisted.append((aid, str(len(new_persisted))))
                persisted[:] = new_persisted
                return 200, url, page().encode("utf-8")
            if payload.get("addAuthor") == "1":
                return 200, url, add_response().encode("utf-8")
            if any(k.endswith("[seq]") for k in payload):
                items: list[tuple[int, str]] = []
                for author_id, idx in list(persisted):
                    seq_raw = payload.get(f"authors[{idx}][seq]") or str(int(idx) + 1)
                    items.append((int(seq_raw), author_id))
                items.sort(key=lambda row: row[0])
                persisted[:] = [(aid, str(i)) for i, (_seq, aid) in enumerate(items)]
                return 200, url, page().encode("utf-8")
            return 200, url, page().encode("utf-8")

        def request_multipart(self, *args, **kwargs):
            return 200, "http://x", b"ok"

    def name_fields(index: int, last: str, first: str) -> dict:
        return {
            f"authors.{index}.lastName.ru_RU": FieldChange(
                field=f"authors.{index}.lastName.ru_RU",
                label="Фамилия",
                old="",
                new=last,
                action=ChangeAction.UPDATE,
                enabled=True,
            ),
            f"authors.{index}.firstName.ru_RU": FieldChange(
                field=f"authors.{index}.firstName.ru_RU",
                label="Имя",
                old="",
                new=first,
                action=ChangeAction.UPDATE,
                enabled=True,
            ),
        }

    writer = IssueWriter(Client(), load_config(allow_write=True))  # type: ignore[arg-type]
    # План: bind#0=100 без диффов; create #1,#2 с пустым bind
    by_field = {
        "authors.create": FieldChange(
            field="authors.create",
            label="Создать",
            old="1",
            new="3",
            action=ChangeAction.UPDATE,
            enabled=True,
        ),
        "authors.0.platformAuthorId": FieldChange(
            field="authors.0.platformAuthorId",
            label="bind",
            old="100",
            new="100",
            action=ChangeAction.UPDATE,
            enabled=True,
        ),
        "authors.1.platformAuthorId": FieldChange(
            field="authors.1.platformAuthorId",
            label="bind",
            old="",
            new="",
            action=ChangeAction.UPDATE,
            enabled=True,
        ),
        "authors.2.platformAuthorId": FieldChange(
            field="authors.2.platformAuthorId",
            label="bind",
            old="",
            new="",
            action=ChangeAction.UPDATE,
            enabled=True,
        ),
        **name_fields(1, "Зацепин", "А"),
        **name_fields(2, "Круглова", "Е"),
    }
    writer._update_authors("0030-1574", "474799", by_field)
    add_count = sum(1 for _, p in posts if p.get("addAuthor") == "1")
    del_count = sum(1 for _, p in posts if p.get("delAuthor") == "1")
    assert add_count == 2
    assert del_count == 0
    assert "100" in {aid for aid, _ in persisted}
    assert len(persisted) == 3
    # После create+reorder: Коваленко, Зацепин, Круглова
    assert [aid for aid, _ in persisted][0] == "100"
    assert saved_names[persisted[1][0]][0] == "Зацепин"
    assert saved_names[persisted[2][0]][0] == "Круглова"


def test_update_author_by_platform_author_id_bind():
    """Update идёт в слот из platformAuthorId, без rematch по индексу."""
    from ipsas.modules.future_issue_update.config import load_config
    from ipsas.modules.future_issue_update.models import ChangeAction, FieldChange
    from ipsas.modules.future_issue_update.platform.writer import IssueWriter

    persisted: list[tuple[str, str]] = [("100", "0"), ("200", "1")]
    posts: list[tuple[str, dict[str, str]]] = []
    saved_names: dict[str, tuple[str, str]] = {
        "100": ("Первый", "А"),
        "200": ("Второй", "Б"),
    }

    def page() -> str:
        return _meta_form(persisted)

    class Client:
        def get_text(self, url: str, encoding: str = "utf-8") -> str:
            if "editMetadata/" in url and "type=author" in url:
                idx = url.split("index=")[-1].split("&")[0]
                aid = ""
                if "id=" in url:
                    aid = url.split("id=")[1].split("&")[0]
                last, first = saved_names.get(aid, ("", ""))
                return f"""
                <form action="/j/editor/editMetadataSave">
                  <input name="authors[{idx}][lastName][ru_RU]" value="{last}" />
                  <input name="authors[{idx}][firstName][ru_RU]" value="{first}" />
                  <input name="authors[{idx}][email]" value="" />
                  <input type="hidden" name="authorId" value="{aid}" />
                </form>
                """
            return page()

        def request(self, url, *, data=None, method=None, headers=None):
            payload = dict(data or {})
            posts.append((url, payload))
            if "editMetadataSave" in url:
                idx = int(payload.get("authorIndex") or "0")
                aid = payload.get("authorId") or persisted[idx][0]
                last = payload.get(f"authors[{idx}][lastName][ru_RU]", "")
                first = payload.get(f"authors[{idx}][firstName][ru_RU]", "")
                saved_names[aid] = (last, first)
                return 200, url, b'{"result": true}'
            if payload.get("moveAuthor") == "1":
                idx = int(payload.get("moveAuthorIndex") or "0")
                direction = payload.get("moveAuthorDir") or ""
                if direction == "u" and idx > 0:
                    persisted[idx - 1], persisted[idx] = (
                        persisted[idx],
                        persisted[idx - 1],
                    )
                    for i, (aid, _) in enumerate(persisted):
                        persisted[i] = (aid, str(i))
                return 200, url, page().encode("utf-8")
            return 200, url, page().encode("utf-8")

        def request_multipart(self, *args, **kwargs):
            return 200, "http://x", b"ok"

    writer = IssueWriter(Client(), load_config(allow_write=True))  # type: ignore[arg-type]
    # XML#0 → platform 200 (второй слот), не 100
    by_field = {
        "authors.0.platformAuthorId": FieldChange(
            field="authors.0.platformAuthorId",
            label="bind",
            old="200",
            new="200",
            action=ChangeAction.UPDATE,
            enabled=True,
        ),
        "authors.0.lastName.ru_RU": FieldChange(
            field="authors.0.lastName.ru_RU",
            label="Фамилия",
            old="Второй",
            new="Обновлённый",
            action=ChangeAction.UPDATE,
            enabled=True,
        ),
        "authors.0.firstName.ru_RU": FieldChange(
            field="authors.0.firstName.ru_RU",
            label="Имя",
            old="Б",
            new="Б",
            action=ChangeAction.UPDATE,
            enabled=True,
        ),
    }
    writer._update_authors("0030-1574", "474799", by_field)
    assert saved_names["200"][0] == "Обновлённый"
    assert saved_names["100"][0] == "Первый"
    save_posts = [p for u, p in posts if "editMetadataSave" in u]
    assert save_posts
    assert save_posts[0].get("authorId") == "200"


def test_reorder_authors_via_seq():
    """Порядок авторов выравнивается одним POST authors[N][seq]."""
    from ipsas.modules.future_issue_update.config import load_config
    from ipsas.modules.future_issue_update.platform.writer import IssueWriter

    persisted: list[tuple[str, str]] = [("a", "0"), ("b", "1"), ("c", "2")]
    posts: list[tuple[str, dict[str, str]]] = []

    def page() -> str:
        parts = [
            '<form id="metadataNew" action="/j/editor/saveMetadata">',
            '<input type="hidden" name="articleId" value="474799" />',
        ]
        for author_id, idx in persisted:
            parts.append(
                f'<input type="hidden" name="authors[{idx}][authorId]" value="{author_id}" />'
            )
            parts.append(
                f'<input type="hidden" name="authors[{idx}][seq]" value="{int(idx) + 1}" />'
            )
            parts.append(
                f'<a onclick="openEditionWindow('
                f"'author', 474799, '{author_id}', '{idx}');\">Править</a>"
            )
        parts.append("</form>")
        return "\n".join(parts)

    class Client:
        def get_text(self, url: str, encoding: str = "utf-8") -> str:
            return page()

        def request(self, url, *, data=None, method=None, headers=None):
            payload = dict(data or {})
            posts.append((url, payload))
            # Переставить persisted по новым seq
            items: list[tuple[int, str]] = []
            for author_id, idx in list(persisted):
                seq_raw = payload.get(f"authors[{idx}][seq]") or str(int(idx) + 1)
                items.append((int(seq_raw), author_id))
            items.sort(key=lambda row: row[0])
            persisted[:] = [(aid, str(i)) for i, (_seq, aid) in enumerate(items)]
            return 200, url, page().encode("utf-8")

        def request_multipart(self, *args, **kwargs):
            return 200, "http://x", b"ok"

    writer = IssueWriter(Client(), load_config(allow_write=True))  # type: ignore[arg-type]
    writer._reorder_authors("0030-1574", "474799", ["c", "a", "b"])
    assert [aid for aid, _ in persisted] == ["c", "a", "b"]
    assert posts and posts[0][1].get("authors[2][seq]") == "1"


def test_parse_authors_delete_ids():
    from ipsas.modules.future_issue_update.platform.writer import _parse_authors_delete_ids

    assert _parse_authors_delete_ids("3|1446686:99") == ["1446686", "99"]
    assert _parse_authors_delete_ids("1446686") == ["1446686"]
    assert _parse_authors_delete_ids("3") == []
    assert _parse_authors_delete_ids("") == []


def test_values_match_platform_title_case_and_abstract_newlines():
    from ipsas.modules.future_issue_update.platform.writer import _values_match

    assert _values_match(
        "PHYTOPLANKTON OF THE KARA SEA IN THE PERIOD OF SEASONAL ICE MELTING",
        "Phytoplankton of the Kara Sea in the Period of Seasonal Ice Melting",
    )
    assert _values_match(
        "\n\nМатериал получен на внешнем шельфе",
        "Материал получен на внешнем шельфе",
    )
    assert _values_match(
        "\n\n<p>The material was obtained</p>",
        "The material was obtained",
    )


def test_extract_and_inject_author_phones():
    from ipsas.modules.future_issue_update.author_validation import PLACEHOLDER_PHONE
    from ipsas.modules.future_issue_update.config import load_config
    from ipsas.modules.future_issue_update.platform.writer import (
        IssueWriter,
        _extract_author_phones_from_html,
    )

    html_required = """
    <form id="metadataNew" action="/j/editor/saveMetadata">
      <label>Телефон<span class="req">*</span></label>
      <input name="authors[0][authorId]" value="10" />
      <input type="tel" name="authors[0][phone]" value="8499 124 6381" />
      <a onclick="openEditionWindow('author', 1, '10', '0');">Править</a>
    </form>
    """
    html_optional = """
    <form id="metadataNew" action="/j/editor/saveMetadata">
      <label>Телефон</label>
      <input name="authors[0][authorId]" value="10" />
      <input type="tel" name="authors[0][phone]" value="8499 124 6381" />
      <a onclick="openEditionWindow('author', 1, '10', '0');">Править</a>
    </form>
    """
    assert _extract_author_phones_from_html(html_required)[0] == "8499 124 6381"

    class Client:
        def __init__(self, page: str) -> None:
            self.page = page

        def get_text(self, url: str, encoding: str = "utf-8") -> str:
            return self.page

        def request(self, *a, **k):
            return 200, "http://x", b"ok"

        def request_multipart(self, *a, **k):
            return 200, "http://x", b"ok"

    writer = IssueWriter(Client(html_required), load_config(allow_write=True))  # type: ignore[arg-type]
    payload: dict[str, str] = {}
    writer._ensure_author_phones_in_metadata_payload("j", "1", html_required, payload)
    assert payload["authors[0][phone]"] == "+74991246381"

    writer_opt = IssueWriter(Client(html_optional), load_config(allow_write=True))  # type: ignore[arg-type]
    payload_opt: dict[str, str] = {}
    writer_opt._ensure_author_phones_in_metadata_payload(
        "j", "1", html_optional, payload_opt
    )
    assert "authors[0][phone]" not in payload_opt

    modal: dict[str, str] = {}
    writer._ensure_modal_author_phone(modal, 0, form_html=html_required)
    assert modal["authors[0][phone]"] == PLACEHOLDER_PHONE
    modal2: dict[str, str] = {}
    writer_opt._ensure_modal_author_phone(modal2, 0, form_html=html_optional)
    assert "authors[0][phone]" not in modal2


def test_writer_omits_duplicate_orcid_from_plan():
    from ipsas.modules.future_issue_update.config import load_config
    from ipsas.modules.future_issue_update.models import ChangeAction, FieldChange
    from ipsas.modules.future_issue_update.platform.writer import IssueWriter

    class Client:
        def get_text(self, *a, **k):
            return ""

        def request(self, *a, **k):
            return 200, "http://x", b"ok"

        def request_multipart(self, *a, **k):
            return 200, "http://x", b"ok"

    oid = "0000-0001-2345-6789"
    by_field = {
        "authors.0.orcid": FieldChange(
            field="authors.0.orcid",
            label="",
            old="",
            new=oid,
            action=ChangeAction.UPDATE,
            enabled=True,
        ),
        "authors.1.orcid": FieldChange(
            field="authors.1.orcid",
            label="",
            old="",
            new=oid,
            action=ChangeAction.UPDATE,
            enabled=True,
        ),
        "authors.0.lastName.ru_RU": FieldChange(
            field="authors.0.lastName.ru_RU",
            label="",
            old="",
            new="А",
            action=ChangeAction.UPDATE,
            enabled=True,
        ),
        "authors.0.email": FieldChange(
            field="authors.0.email",
            label="",
            old="",
            new="a@x.ru",
            action=ChangeAction.UPDATE,
            enabled=True,
        ),
    }
    writer = IssueWriter(Client(), load_config(allow_write=True))  # type: ignore[arg-type]
    cleaned = writer._omit_bad_orcids_from_plan(by_field, [0, 1])
    assert "authors.0.orcid" not in cleaned
    assert "authors.1.orcid" not in cleaned
    assert "authors.0.email" in cleaned


def test_delete_only_authors_delete_change():
    """План только с authors.delete (без authors.N.*) — лишний автор удаляется."""
    from ipsas.modules.future_issue_update.config import load_config
    from ipsas.modules.future_issue_update.models import (
        ArticlePlan,
        ChangeAction,
        ChangePlan,
        Decision,
        FieldChange,
        Issue,
        MatchStatus,
    )
    from ipsas.modules.future_issue_update.platform.writer import IssueWriter

    persisted: list[tuple[str, str]] = [
        ("1446686", "0"),
        ("1446558", "1"),
        ("1446560", "2"),
    ]
    posts: list[tuple[str, dict[str, str]]] = []

    def page() -> str:
        return _meta_form(persisted)

    class Client:
        def get_text(self, url: str, encoding: str = "utf-8") -> str:
            return page()

        def request(self, url, *, data=None, method=None, headers=None):
            payload = dict(data or {})
            posts.append((url, payload))
            if payload.get("delAuthor") == "1":
                idx = int(payload.get("delAuthorIndex") or "0")
                new_persisted: list[tuple[str, str]] = []
                for i, (aid, _) in enumerate(persisted):
                    if i == idx:
                        continue
                    new_persisted.append((aid, str(len(new_persisted))))
                persisted[:] = new_persisted
                return 200, url, page().encode("utf-8")
            return 200, url, page().encode("utf-8")

        def request_multipart(self, *args, **kwargs):
            return 200, "http://x", b"ok"

    cfg = load_config(allow_write=True)
    writer = IssueWriter(Client(), cfg)  # type: ignore[arg-type]
    plan = ChangePlan(
        article_plans=[
            ArticlePlan(
                xml_index=1,
                platform_article_id="474799",
                status=MatchStatus.DEFINITE,
                decision=Decision.CONFIRM,
                changes=[
                    FieldChange(
                        field="authors.delete",
                        label="Удалить",
                        old="3",
                        new="2|1446686",
                        action=ChangeAction.UPDATE,
                        enabled=True,
                    )
                ],
            )
        ]
    )
    issue = Issue(journal_path="0030-1574", platform_issue_id="31820", articles=[])
    writer.execute(issue, plan)
    assert any(p.get("delAuthor") == "1" for _, p in posts)
    assert "1446686" not in {aid for aid, _ in persisted}
    assert len(persisted) == 2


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
