"""Parse issue URL and read existing OJS 2 editor pages via PlatformHttpClient."""

from __future__ import annotations

import logging
import re
from html import unescape
from typing import TYPE_CHECKING
from urllib.parse import urlparse

from bs4 import BeautifulSoup, Tag

from ipsas.modules.future_issue_update.config import AppConfig, load_config
from ipsas.modules.future_issue_update.models import Article, Author, Issue, LocalizedText
from ipsas.modules.future_issue_update.normalize import iso_date, parse_pages, strip_html

if TYPE_CHECKING:
    from ipsas.modules.future_issue_update.pipeline import PlatformHttpClient

logger = logging.getLogger(__name__)

_ISSUE_URL_RE = re.compile(
    r"/(?P<journal>[^/]+)/(?:editor/issueToc|editor/issueData|issue/view)/(?P<issue_id>\d+)",
    re.I,
)


class PlatformReadError(RuntimeError):
    """Cannot read issue or article pages."""


def parse_issue_url(url: str) -> tuple[str, str]:
    parsed = urlparse(url.strip())
    match = _ISSUE_URL_RE.search(parsed.path)
    if not match:
        raise PlatformReadError(
            "URL выпуска должен содержать /{journal}/editor/issueToc/{id} "
            "или /{journal}/issue/view/{id}"
        )
    return match.group("journal"), match.group("issue_id")


def _soup(text: str) -> BeautifulSoup:
    return BeautifulSoup(text, "html.parser")


def _form_value(soup: BeautifulSoup, name: str) -> str:
    node = soup.find(attrs={"name": name})
    if node is None:
        return ""
    if node.name == "textarea":
        return unescape(node.decode_contents() or "")
    if node.name == "select":
        selected = node.find("option", selected=True) or node.find("option")
        if selected is None:
            return ""
        return unescape(str(selected.get("value") or selected.get_text(strip=True)))
    return unescape(str(node.get("value") or ""))


def _selected_label(soup: BeautifulSoup, name: str) -> str:
    node = soup.find("select", attrs={"name": name})
    if not isinstance(node, Tag):
        return ""
    selected = node.find("option", selected=True)
    if not isinstance(selected, Tag):
        return ""
    return selected.get_text(strip=True)


def read_issue(
    client: "PlatformHttpClient",
    issue_url: str,
    config: AppConfig | None = None,
) -> Issue:
    cfg = config or load_config()
    journal, issue_id = parse_issue_url(issue_url)
    toc_url = cfg.format_url(
        cfg.platform.urls.issue_toc, journal=journal, issue_id=issue_id
    )
    data_url = cfg.format_url(
        cfg.platform.urls.issue_data, journal=journal, issue_id=issue_id
    )

    toc_html = client.get_text(toc_url)
    if "signinForm" in toc_html:
        raise PlatformReadError("Нет доступа к содержанию выпуска: требуется авторизация")
    data_html = client.get_text(data_url)

    issue = _parse_issue_data(data_html, journal, issue_id, toc_url)
    issue.articles = _parse_toc(toc_html)
    issue.section_titles = list(dict.fromkeys(a.section for a in issue.articles if a.section))

    for article in issue.articles:
        if not article.platform_article_id:
            continue
        try:
            _enrich_article(client, cfg, journal, article)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Не удалось прочитать статью %s: %s", article.platform_article_id, exc)
    return issue


def _parse_issue_data(html_text: str, journal: str, issue_id: str, source_url: str) -> Issue:
    soup = _soup(html_text)
    year = _form_value(soup, "year")
    return Issue(
        source_url=source_url,
        journal_path=journal,
        platform_issue_id=issue_id,
        volume=_form_value(soup, "volume"),
        number=_form_value(soup, "number"),
        year=year,
        pages=_form_value(soup, "pages"),
        title=_form_value(soup, "title[ru_RU]") or _form_value(soup, "title"),
        date=year,
        source="platform",
    )


def _parse_toc(html_text: str) -> list[Article]:
    soup = _soup(html_text)
    articles: list[Article] = []
    content = soup.find(id="content") or soup
    current_section = ""
    sequence = 0
    if not isinstance(content, Tag):
        return articles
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
        toc_id = row_id.split("-", 1)[-1]
        link = node.find("a", href=re.compile(r"/editor/submission/\d+"))
        article_id = None
        title = ""
        if isinstance(link, Tag):
            href = str(link.get("href") or "")
            m = re.search(r"/editor/submission/(\d+)", href)
            if m:
                article_id = str(m.group(1))
            title = link.get_text(" ", strip=True)
        pages_input = node.find("input", attrs={"name": re.compile(r"^pages\[")})
        pages = ""
        if isinstance(pages_input, Tag):
            pages = str(pages_input.get("value") or "")
            if not article_id:
                name = str(pages_input.get("name") or "")
                m = re.search(r"pages\[(\d+)]", name)
                if m:
                    article_id = str(m.group(1))
        cells = [c.get_text(" ", strip=True) for c in node.find_all("td")]
        surnames_raw = cells[1] if len(cells) > 1 else ""
        authors = [
            Author(seq=i + 1, surnames={"ru_RU": name})
            for i, name in enumerate(_split_toc_authors(surnames_raw))
        ]
        start, end, canonical = parse_pages(pages)
        sequence += 1
        articles.append(
            Article(
                sequence=sequence,
                platform_article_id=str(article_id) if article_id else None,
                platform_toc_id=toc_id,
                titles=LocalizedText(values={"ru_RU": title}),
                titles_plain=LocalizedText(values={"ru_RU": strip_html(title)}),
                authors=authors,
                pages=canonical or pages,
                pages_from=start,
                pages_to=end,
                section=current_section,
                source="platform",
            )
        )
    return articles


def _split_toc_authors(raw: str) -> list[str]:
    text = re.sub(r"\s+", " ", raw).strip()
    if not text:
        return []
    return [p.strip(" ,;") for p in text.split(",") if p.strip(" ,;")]


def _enrich_article(
    client: "PlatformHttpClient",
    cfg: AppConfig,
    journal: str,
    article: Article,
) -> None:
    article_id = article.platform_article_id or ""
    meta_url = cfg.format_url(
        cfg.platform.urls.view_metadata, journal=journal, article_id=article_id
    )
    editing_url = cfg.format_url(
        cfg.platform.urls.submission_editing, journal=journal, article_id=article_id
    )
    submission_url = cfg.format_url(
        cfg.platform.urls.submission, journal=journal, article_id=article_id
    )
    meta_html = client.get_text(meta_url)
    _fill_metadata(article, _soup(meta_html), doi_prefix=cfg.platform.doi_prefix)
    try:
        editing_html = client.get_text(editing_url)
        _fill_editing(article, _soup(editing_html))
    except Exception as exc:  # noqa: BLE001
        logger.debug("submissionEditing %s: %s", article_id, exc)
    try:
        sub_html = client.get_text(submission_url)
        _fill_submission(article, _soup(sub_html))
    except Exception as exc:  # noqa: BLE001
        logger.debug("submission %s: %s", article_id, exc)


_DOI_RE = re.compile(r"10\.\d{4,9}/\S+")


def _parse_article_doi(soup: BeautifulSoup, doi_prefix: str = "10.7868/") -> str:
    """Read article DOI from suffix input, full-doi field, or assigned-id text."""
    prefix = doi_prefix or "10.7868/"
    if not prefix.endswith("/"):
        prefix += "/"
    suffix = _form_value(soup, "doiSuffix").strip()
    if suffix:
        if suffix.lower().startswith("10."):
            return suffix
        return prefix + suffix.lstrip("/")
    full = _form_value(soup, "doi").strip()
    if full:
        return full
    block = soup.find(id="pub-id::doi")
    if isinstance(block, Tag):
        link = block.find("a", href=re.compile(r"doi\.org/", re.I))
        if isinstance(link, Tag):
            href = unescape(str(link.get("href") or ""))
            found = _DOI_RE.search(href)
            if found:
                return found.group(0).rstrip(".,;)")
        found = _DOI_RE.search(block.get_text(" ", strip=True))
        if found:
            return found.group(0).rstrip(".,;)")
    return ""


def _fill_metadata(
    article: Article,
    soup: BeautifulSoup,
    doi_prefix: str = "10.7868/",
) -> None:
    ru = _form_value(soup, "title[ru_RU]")
    en = _form_value(soup, "title[en_US]")
    if ru:
        article.titles.values["ru_RU"] = ru
        article.titles_plain.values["ru_RU"] = strip_html(ru)
    if en:
        article.titles.values["en_US"] = en
        article.titles_plain.values["en_US"] = strip_html(en)
    abs_ru = _form_value(soup, "abstract[ru_RU]")
    abs_en = _form_value(soup, "abstract[en_US]")
    if abs_ru:
        article.abstracts.values["ru_RU"] = abs_ru
    if abs_en:
        article.abstracts.values["en_US"] = abs_en
    subj_ru = _form_value(soup, "subject[ru_RU]")
    subj_en = _form_value(soup, "subject[en_US]")
    if subj_ru:
        article.keywords["ru_RU"] = [subj_ru.strip()]
    if subj_en:
        article.keywords["en_US"] = [subj_en.strip()]
    article.udk = _form_value(soup, "UDKCode")
    article.language = _form_value(soup, "language")
    art_type = _form_value(soup, "artType")
    article.art_type = art_type or _selected_label(soup, "artType")
    article.citations = _form_value(soup, "citations")
    article.citations_ru = _form_value(soup, "localeCitations[ru_RU]")
    fund_ru = _form_value(soup, "sponsor[ru_RU]")
    fund_en = _form_value(soup, "sponsor[en_US]")
    if fund_ru:
        article.funding.values["ru_RU"] = fund_ru
    if fund_en:
        article.funding.values["en_US"] = fund_en
    article.doi = _parse_article_doi(soup, doi_prefix)
    authors = _parse_metadata_authors(soup)
    # После viewMetadata всегда заменяем TOC-заглушки (фамилии из issueToc):
    # иначе план думает, что слотов авторов больше, чем есть authorId.
    has_author_id_inputs = bool(
        soup.find("input", attrs={"name": re.compile(r"^authors\[\d+]\[authorId]")})
    )
    if authors or has_author_id_inputs:
        article.authors = authors


def _parse_metadata_authors(soup: BeautifulSoup) -> list[Author]:
    authors: dict[int, Author] = {}
    for node in soup.find_all(id=re.compile(r"^authors\[\d+]\[lastName]\[")):
        node_id = str(node.get("id") or "")
        m = re.match(r"authors\[(\d+)]\[lastName]\[([^\]]+)]", node_id)
        if not m:
            continue
        idx, lang = int(m.group(1)), m.group(2)
        author = authors.setdefault(idx, Author(seq=idx + 1))
        author.surnames[lang] = node.get_text(" ", strip=True)
    for node in soup.find_all(id=re.compile(r"^authors\[\d+]\[firstName]\[")):
        node_id = str(node.get("id") or "")
        m = re.match(r"authors\[(\d+)]\[firstName]\[([^\]]+)]", node_id)
        if not m:
            continue
        idx, lang = int(m.group(1)), m.group(2)
        author = authors.setdefault(idx, Author(seq=idx + 1))
        author.given[lang] = node.get_text(" ", strip=True)
    for node in soup.find_all(id=re.compile(r"^authors\[\d+]\[middleName]\[")):
        node_id = str(node.get("id") or "")
        m = re.match(r"authors\[(\d+)]\[middleName]\[([^\]]+)]", node_id)
        if not m:
            continue
        idx, lang = int(m.group(1)), m.group(2)
        author = authors.setdefault(idx, Author(seq=idx + 1))
        author.middle[lang] = node.get_text(" ", strip=True)
        author.initials[lang] = node.get_text(" ", strip=True)
    for hidden in soup.find_all("input", attrs={"name": re.compile(r"^authors\[\d+]\[authorId]")}):
        name = str(hidden.get("name") or "")
        m = re.match(r"authors\[(\d+)]\[authorId]", name)
        if not m:
            continue
        idx = int(m.group(1))
        author = authors.setdefault(idx, Author(seq=idx + 1))
        author.platform_author_id = str(hidden.get("value") or "")
    for email_wrap in soup.find_all(id=re.compile(r"^authors\[\d+]\[email]$")):
        node_id = str(email_wrap.get("id") or "")
        m = re.match(r"authors\[(\d+)]\[email]", node_id)
        if not m or not isinstance(email_wrap, Tag):
            continue
        idx = int(m.group(1))
        author = authors.setdefault(idx, Author(seq=idx + 1))
        author.email = _author_block_value(email_wrap)
    for orcid_wrap in soup.find_all(id=re.compile(r"^authors\[\d+]\[orcid]$")):
        node_id = str(orcid_wrap.get("id") or "")
        m = re.match(r"authors\[(\d+)]\[orcid]", node_id)
        if not m or not isinstance(orcid_wrap, Tag):
            continue
        idx = int(m.group(1))
        author = authors.setdefault(idx, Author(seq=idx + 1))
        author.orcid = _author_block_value(orcid_wrap)
    for node in soup.find_all(id=re.compile(r"^authors\[\d+]\[affiliation]\[")):
        node_id = str(node.get("id") or "")
        m = re.match(r"authors\[(\d+)]\[affiliation]\[([^\]]+)]", node_id)
        if not m:
            continue
        idx, lang = int(m.group(1)), m.group(2)
        author = authors.setdefault(idx, Author(seq=idx + 1))
        author.affiliation[lang] = node.get_text(" ", strip=True)
    for node in soup.find_all(id=re.compile(r"^authors\[\d+]\[address]\[")):
        node_id = str(node.get("id") or "")
        m = re.match(r"authors\[(\d+)]\[address]\[([^\]]+)]", node_id)
        if not m:
            continue
        idx, lang = int(m.group(1)), m.group(2)
        author = authors.setdefault(idx, Author(seq=idx + 1))
        author.address[lang] = node.get_text(" ", strip=True)
    for node in soup.find_all(id=re.compile(r"^authors\[\d+]\[biography]\[")):
        node_id = str(node.get("id") or "")
        m = re.match(r"authors\[(\d+)]\[biography]\[([^\]]+)]", node_id)
        if not m:
            continue
        idx, lang = int(m.group(1)), m.group(2)
        author = authors.setdefault(idx, Author(seq=idx + 1))
        author.other_info[lang] = node.get_text(" ", strip=True)
    return [authors[i] for i in sorted(authors)]


def _author_block_value(wrap: Tag) -> str:
    labeled = [n.get_text(" ", strip=True) for n in wrap.find_all("div", attrs={"type": "label"})]
    labeled = [t for t in labeled if t]
    if labeled:
        return labeled[-1]
    texts = [t.strip() for t in wrap.stripped_strings if t.strip()]
    skip = {"email", "orcid id", "orcid"}
    values = [t for t in texts if t.casefold() not in skip]
    return values[-1] if values else ""


def _fill_editing(article: Article, soup: BeautifulSoup) -> None:
    submitted = _form_value(soup, "dateSubmitted")
    accepted = _form_value(soup, "dateAccepted")
    published = _form_value(soup, "datePublished")
    if submitted:
        article.date_received = iso_date(submitted)
    if accepted:
        article.date_accepted = iso_date(accepted)
    if published:
        article.date_published = iso_date(published)
    galleys: list[str] = []
    for link in soup.find_all("a", class_="file"):
        text = link.get_text(strip=True)
        if text.lower().endswith(".pdf"):
            galleys.append(text)
    article.galley_filenames = galleys


def _fill_submission(article: Article, soup: BeautifulSoup) -> None:
    selected = soup.find("select", attrs={"name": "section"})
    if isinstance(selected, Tag):
        opt = selected.find("option", selected=True)
        if isinstance(opt, Tag):
            article.platform_section_id = str(opt.get("value") or "")
            label = opt.get_text(strip=True)
            if label:
                article.section = label
                return
    for row in soup.find_all("tr"):
        label = row.find("td", class_="label")
        value = row.find("td", class_="value")
        if label and value and "Раздел" in label.get_text() and "Изменить" not in label.get_text():
            article.section = value.get_text(" ", strip=True)
            break
