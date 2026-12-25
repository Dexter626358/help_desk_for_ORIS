"""Тесты архивации всех статей будущего выпуска."""

from __future__ import annotations

import pytest

from ipsas.config.settings import reset_settings
from ipsas.modules.archive_issue.models import IssueArticle
from ipsas.modules.archive_issue.parser import (
    parse_issue_ref,
    parse_issue_toc,
)
from ipsas.modules.archive_issue.service import archive_article, process_issue
from ipsas.web.app import create_app

TOC_HTML = """
<div id="content">
  <h4>Статьи ↑↓</h4>
  <table>
    <tr id="article-9001">
      <td>1</td>
      <td>Иванов, Петров</td>
      <td><a href="/0028-2421/editor/submission/352748">Первая статья</a></td>
      <td><input type="text" name="pages[352748]" value="1-10" /></td>
    </tr>
    <tr id="article-9002">
      <td>2</td>
      <td>Сидоров</td>
      <td><a href="https://journals.rcsi.science/0028-2421/editor/submission/352749">Вторая без страниц</a></td>
    </tr>
  </table>
</div>
"""

REJECT_HTML = """
<form id="emailForm" action="/0028-2421/editor/email" method="post">
  <input type="hidden" name="articleId" value="{article_id}" />
  <input type="submit" name="send[skip]" value="Пропустить" />
</form>
"""

DETAIL_HTML = """
<td class="label">Отправитель</td><td>Любой Автор</td>
"""


@pytest.fixture()
def app(tmp_path, monkeypatch):
    monkeypatch.setenv("IPSAS_ENV", "development")
    monkeypatch.delenv("SECRET_KEY", raising=False)
    reset_settings()
    from ipsas.config import settings as settings_mod

    settings = settings_mod.get_settings()
    monkeypatch.setattr(settings, "temp_dir", tmp_path / "temp")
    (tmp_path / "temp").mkdir(parents=True, exist_ok=True)
    application = create_app(testing=True)
    yield application
    reset_settings()


@pytest.fixture()
def client(app):
    return app.test_client()


class _FakeAuth:
    base_url = "https://journals.rcsi.science"

    def __init__(self, pages: dict[str, str], *, post_status: int = 200) -> None:
        self.pages = pages
        self.post_status = post_status
        self.posts: list[tuple[str, dict[str, str]]] = []
        self.gets: list[str] = []

    def get_text(self, url: str, encoding: str = "utf-8") -> str:
        del encoding
        self.gets.append(url)
        for key, html in self.pages.items():
            if key in url:
                return html
        raise AssertionError(f"unexpected GET {url}")

    def request(
        self,
        url: str,
        *,
        data: dict[str, str] | None = None,
        method: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, str, bytes]:
        del method, headers
        if data is not None:
            self.posts.append((url, dict(data)))
            return self.post_status, url, b"ok"
        return 200, url, self.get_text(url).encode("utf-8")


def test_parse_issue_ref_toc_and_data():
    base, journal, issue_id = parse_issue_ref(
        "https://journals.rcsi.science/0028-2421/editor/issueToc/27870"
    )
    assert base == "https://journals.rcsi.science"
    assert journal == "0028-2421"
    assert issue_id == 27870

    _, journal2, issue_id2 = parse_issue_ref(
        "journals.rcsi.science/0028-2421/editor/issueData/27870"
    )
    assert journal2 == "0028-2421"
    assert issue_id2 == 27870


def test_parse_issue_ref_rejects_public_view():
    with pytest.raises(ValueError, match="issueToc"):
        parse_issue_ref("https://journals.rcsi.science/0028-2421/issue/view/27870")


def test_parse_issue_toc_keeps_articles_without_pages():
    articles = parse_issue_toc(
        TOC_HTML,
        base_url="https://journals.rcsi.science",
        journal="0028-2421",
    )
    assert [a.article_id for a in articles] == [352748, 352749]
    assert articles[0].title == "Первая статья"
    assert articles[0].pages == "1-10"
    assert articles[1].title == "Вторая без страниц"
    assert articles[1].pages == ""
    assert articles[0].section == "Статьи"


def test_archive_article_dry_run_ignores_sender():
    auth = _FakeAuth(
        {
            "/editor/submission/352748": DETAIL_HTML,
            "unsuitableSubmission": REJECT_HTML.format(article_id=352748),
        }
    )
    article = IssueArticle(
        article_id=352748,
        title="Первая статья",
        url="/0028-2421/editor/submission/352748",
    )
    result = archive_article(
        auth,
        "0028-2421",
        27870,
        article,
        dry_run=True,
    )
    assert result.status == "dry_run"
    assert result.sender == "Любой Автор"
    assert auth.posts == []


def test_archive_article_posts_skip_email():
    auth = _FakeAuth(
        {
            "/editor/submission/352748": DETAIL_HTML,
            "unsuitableSubmission": REJECT_HTML.format(article_id=352748),
        }
    )
    article = IssueArticle(
        article_id=352748,
        title="Первая статья",
        url="/0028-2421/editor/submission/352748",
    )
    result = archive_article(
        auth,
        "0028-2421",
        27870,
        article,
        dry_run=False,
    )
    assert result.status == "archived"
    assert len(auth.posts) == 1
    assert "send[skip]" in auth.posts[0][1]


def test_process_issue_archives_all_and_verifies():
    empty_toc = '<div id="content"><h4>Статьи</h4></div>'
    pages = {
        "issueToc/27870": TOC_HTML,
        "/editor/submission/352748": DETAIL_HTML,
        "/editor/submission/352749": DETAIL_HTML,
        "articleId=352748": REJECT_HTML.format(article_id=352748),
        "articleId=352749": REJECT_HTML.format(article_id=352749),
    }
    auth = _FakeAuth(pages)

    results = process_issue(
        auth,
        "0028-2421",
        27870,
        delay=0,
        dry_run=False,
        verify=False,
    )
    assert [r.status for r in results] == ["archived", "archived"]
    assert len(auth.posts) == 2
    assert all("send[skip]" in payload for _url, payload in auth.posts)

    auth.pages["issueToc/27870"] = TOC_HTML
    results_fail = process_issue(
        auth,
        "0028-2421",
        27870,
        delay=0,
        dry_run=False,
        verify=True,
    )
    assert [r.status for r in results_fail] == ["verify_failed", "verify_failed"]

    auth.pages["issueToc/27870"] = empty_toc
    results_empty = process_issue(
        auth,
        "0028-2421",
        27870,
        delay=0,
        dry_run=False,
        verify=True,
    )
    assert results_empty == []


def test_execute_rejects_public_view_before_dns(monkeypatch):
    from ipsas.services import archive_issue as svc

    monkeypatch.setattr(
        svc,
        "validate_issue_url",
        lambda url: (_ for _ in ()).throw(AssertionError("DNS should not run")),
    )
    with pytest.raises(ValueError, match="issueToc"):
        svc.execute(
            issue_url="https://journals.rcsi.science/0028-2421/issue/view/27870",
            dry_run=True,
        )


def test_archive_issue_page_renders(client):
    resp = client.get("/services/archive-issue")
    assert resp.status_code == 200
    body = resp.get_data(as_text=True)
    assert "Архивация статей будущего выпуска" in body
    assert "issue_url" in body
    assert "issueToc/27870" in body
