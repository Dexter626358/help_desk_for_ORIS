"""Parse РИНЦ / JournalDoc XML into the canonical issue model."""

from __future__ import annotations

import xml.etree.ElementTree as ET
from pathlib import Path

from ipsas.modules.future_issue_update.config import AppConfig, load_config
from ipsas.modules.future_issue_update.models import Article, Author, Issue, LocalizedText
from ipsas.modules.future_issue_update.normalize import (
    parse_pages,
    preserve_inline_markup,
    split_initials,
    strip_html,
)


def _inner_xml(element: ET.Element | None) -> str:
    if element is None:
        return ""
    parts: list[str] = [element.text or ""]
    for child in list(element):
        parts.append(ET.tostring(child, encoding="unicode"))
    return "".join(parts).strip()


def _rich_xml_text(element: ET.Element | None) -> str:
    """Inner XML with <sub>/<sup> kept and pretty-print breaks squeezed."""
    return preserve_inline_markup(_inner_xml(element))


def _text(element: ET.Element | None) -> str:
    if element is None or element.text is None:
        return ""
    return element.text.strip()


def _lang(element: ET.Element, config: AppConfig) -> str:
    raw = (element.get("lang") or "RUS").upper()
    return config.platform.locales_xml_to_ojs.get(raw, raw)


def _keyword_lists(el: ET.Element, config: AppConfig) -> dict[str, list[str]]:
    keywords: dict[str, list[str]] = {}
    for group in el.findall("./keywords/kwdGroup"):
        lang = _lang(group, config)
        collected: list[str] = []
        for node in group.findall("keyword"):
            text = _rich_xml_text(node)
            if text:
                collected.append(text)
        keywords[lang] = collected
    return keywords


def _reference_texts_by_locale(el: ET.Element, config: AppConfig) -> dict[str, list[str]]:
    """UNK references are copied to both ru_RU and en_US platform fields."""
    grouped: dict[str, list[str]] = {"ru_RU": [], "en_US": []}
    for ref in el.findall("./references/reference"):
        info = ref.find("refInfo")
        text_el = info.find("text") if info is not None else None
        text = _rich_xml_text(text_el if text_el is not None else info)
        if not text:
            continue
        raw = ((info.get("lang") if info is not None else None) or "UNK").upper()
        if raw == "UNK":
            grouped["ru_RU"].append(text)
            grouped["en_US"].append(text)
            continue
        loc = config.platform.locales_xml_to_ojs.get(raw, raw)
        grouped.setdefault(loc, []).append(text)
    return grouped


def parse_xml_issue(path: Path | str, config: AppConfig | None = None) -> Issue:
    cfg = config or load_config()
    xml_path = Path(path)
    root = ET.parse(xml_path).getroot()

    issue_el = root.find("issue")
    if issue_el is None:
        raise ValueError(f"В XML нет элемента <issue>: {xml_path}")

    journal_title = ""
    info = root.find("journalInfo")
    if info is not None:
        journal_title = _text(info.find("title"))

    issue = Issue(
        issn=_text(root.find("issn")),
        eissn=_text(root.find("eissn")),
        title=journal_title,
        volume=_text(issue_el.find("volume")),
        number=_text(issue_el.find("number")),
        pages=_text(issue_el.find("pages")),
        date=_text(issue_el.find("dateUni")),
        source="xml",
    )
    if issue.date:
        year = issue.date.split(".")[-1]
        if year.isdigit() and len(year) == 4:
            issue.year = year

    articles_el = issue_el.find("articles")
    if articles_el is None:
        return issue

    current_section = ""
    xml_index = 0
    sequence = 0
    for child in list(articles_el):
        tag = child.tag.lower()
        if tag == "section":
            titles = []
            for sec in child.findall("secTitle"):
                titles.append(_text(sec))
                if _lang(sec, cfg) == cfg.platform.default_locale or not current_section:
                    current_section = _text(sec)
            issue.section_titles.extend([t for t in titles if t])
            continue
        if tag != "article":
            continue
        sequence += 1
        xml_index += 1
        issue.articles.append(
            _parse_article(child, xml_index, sequence, current_section, cfg)
        )
    return issue


def _parse_article(
    el: ET.Element,
    xml_index: int,
    sequence: int,
    section: str,
    config: AppConfig,
) -> Article:
    pages_raw = _text(el.find("pages"))
    start, end, canonical = parse_pages(pages_raw)

    titles = LocalizedText()
    titles_plain = LocalizedText()
    for node in el.findall("./artTitles/artTitle"):
        lang = _lang(node, config)
        raw = _rich_xml_text(node)
        titles.values[lang] = raw
        titles_plain.values[lang] = strip_html(raw)

    abstracts = LocalizedText()
    for node in el.findall("./abstracts/abstract"):
        abstracts.values[_lang(node, config)] = _rich_xml_text(node)

    keywords = _keyword_lists(el, config)

    authors: list[Author] = []
    for author_el in el.findall("./authors/author"):
        authors.append(_parse_author(author_el, config))

    refs_by_locale = _reference_texts_by_locale(el, config)

    funding = LocalizedText()
    for node in el.findall("./fundings/funding"):
        funding.values[_lang(node, config)] = _rich_xml_text(node)

    pdf_filename = ""
    file_el = el.find("./files/file")
    if file_el is not None:
        pdf_filename = _text(file_el)

    doi = _text(el.find("./codes/doi"))
    udk = _text(el.find("./codes/udk"))

    # Язык статьи: атрибут article → иначе эвристика в author_validation
    if el.get("lang"):
        language = _lang(el, config)
    else:
        language = ""

    return Article(
        xml_index=xml_index,
        sequence=sequence,
        titles=titles,
        titles_plain=titles_plain,
        abstracts=abstracts,
        keywords=keywords,
        authors=authors,
        pages=canonical or pages_raw,
        pages_from=start,
        pages_to=end,
        doi=doi,
        udk=udk,
        art_type=_text(el.find("artType")),
        section=section,
        language=language,
        date_received=_text(el.find("./dates/dateReceived")),
        date_accepted=_text(el.find("./dates/dateAccepted")),
        citations="\n".join(refs_by_locale.get("en_US") or []),
        citations_ru="\n".join(refs_by_locale.get("ru_RU") or []),
        funding=funding,
        pdf_filename=pdf_filename,
        source="xml",
    )


def _parse_author(el: ET.Element, config: AppConfig) -> Author:
    seq_raw = el.get("num") or "0"
    try:
        seq = int(seq_raw)
    except ValueError:
        seq = 0
    author = Author(seq=seq)
    codes = el.find("authorCodes")
    if codes is not None:
        author.orcid = _text(codes.find("orcid"))
    for info in el.findall("individInfo"):
        lang = _lang(info, config)
        author.surnames[lang] = _text(info.find("surname"))
        initials = _text(info.find("initials"))
        author.initials[lang] = initials
        given, middle = split_initials(initials)
        author.given[lang] = given
        author.middle[lang] = middle
        author.affiliation[lang] = _text(info.find("orgName"))
        author.address[lang] = _text(info.find("address"))
        author.other_info[lang] = _text(info.find("otherInfo"))
        email = _text(info.find("email"))
        if email:
            author.email = email
    return author
