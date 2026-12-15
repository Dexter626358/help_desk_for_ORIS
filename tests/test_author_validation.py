"""Обязательные поля авторов, EN→RU, email/ORCID, телефон."""

from __future__ import annotations

from ipsas.modules.future_issue_update.author_validation import (
    PLACEHOLDER_PHONE,
    ensure_required_author_phone,
    fill_missing_emails_from_neighbors,
    fill_missing_ru_from_en,
    is_author_phone_required,
    is_valid_intl_phone,
    normalize_platform_phone,
    required_locales_for_article,
    validate_article_authors,
    validate_authors,
)
from ipsas.modules.future_issue_update.models import Article, Author, ChangeAction
from ipsas.modules.future_issue_update.planner import _author_field_changes


def _author(
    *,
    last_ru: str = "",
    first_ru: str = "",
    last_en: str = "",
    first_en: str = "",
    email: str = "a@example.com",
    orcid: str = "",
) -> Author:
    return Author(
        surnames={"ru_RU": last_ru, "en_US": last_en},
        given={"ru_RU": first_ru, "en_US": first_en},
        email=email,
        orcid=orcid,
    )


def test_normalize_platform_phone():
    assert normalize_platform_phone("") == PLACEHOLDER_PHONE
    assert normalize_platform_phone(None) == PLACEHOLDER_PHONE
    assert normalize_platform_phone("8499 124 6381") == "+74991246381"
    assert normalize_platform_phone("8 (499) 124-63-81") == "+74991246381"
    assert normalize_platform_phone("+79031234567") == "+79031234567"
    assert normalize_platform_phone("79031234567") == "+79031234567"
    assert normalize_platform_phone("9031234567") == "+79031234567"


def test_is_author_phone_required():
    required_html = """
    <label for="authors-0-phone">Телефон<span class="req">*</span></label>
    <input type="tel" name="authors[0][phone]" value="" />
    """
    optional_html = """
    <label for="authors-0-phone">Телефон</label>
    <input type="tel" name="authors[0][phone]" value="" />
    """
    assert is_author_phone_required(required_html) is True
    assert is_author_phone_required(optional_html) is False
    assert is_author_phone_required("") is False


def test_ensure_required_author_phone_only_fixes_bad_values():
    assert is_valid_intl_phone("+79031234567")
    assert not is_valid_intl_phone("8499 124 6381")
    assert not is_valid_intl_phone("")
    assert ensure_required_author_phone("+79031234567") == "+79031234567"
    assert ensure_required_author_phone("8499 124 6381") == "+74991246381"
    assert ensure_required_author_phone("") == PLACEHOLDER_PHONE


def test_fill_missing_ru_from_en_only():
    a = _author(last_en="Smith", first_en="J.", email="s@x.ru")
    assert fill_missing_ru_from_en(a) is True
    assert a.surnames["ru_RU"] == "Smith"
    assert a.given["ru_RU"] == "J."
    # не затирает существующее ru
    a2 = _author(last_ru="Смирнов", first_ru="А.", last_en="Smirnov", first_en="A.")
    assert fill_missing_ru_from_en(a2) is False
    assert a2.surnames["ru_RU"] == "Смирнов"


def test_eng_article_writable_without_ru():
    article = Article(
        language="en_US",
        authors=[_author(last_en="Smith", first_en="J.", email="s@x.ru")],
    )
    statuses, _ = validate_article_authors(article, fill_ru_from_en=True)
    assert statuses[0].writable is True
    assert article.authors[0].surnames.get("ru_RU") == "Smith"


def test_rus_article_writable_without_en():
    article = Article(
        language="ru_RU",
        authors=[_author(last_ru="Иванов", first_ru="В.", email="i@x.ru")],
    )
    statuses, _ = validate_article_authors(article, fill_ru_from_en=True)
    assert statuses[0].writable is True
    assert not article.authors[0].surnames.get("en_US")


def test_missing_required_name_not_writable():
    authors = [_author(email="a@x.ru")]  # нет ФИО
    statuses = validate_authors(authors, required_locales=["ru_RU"])
    assert statuses[0].writable is False


def test_missing_or_bad_email_not_writable():
    a = _author(last_ru="Иванов", first_ru="В.", email="")
    assert validate_authors([a], required_locales=["ru_RU"])[0].writable is False
    b = _author(last_ru="Иванов", first_ru="В.", email="not-an-email")
    assert validate_authors([b], required_locales=["ru_RU"])[0].writable is False


def test_fill_missing_emails_from_neighbors_prefers_previous():
    authors = [
        _author(last_ru="А", first_ru="А", email="first@x.ru"),
        _author(last_ru="Б", first_ru="Б", email=""),
        _author(last_ru="В", first_ru="В", email=""),
    ]
    warnings = fill_missing_emails_from_neighbors(authors)
    assert authors[1].email == "first@x.ru"
    assert authors[2].email == "first@x.ru"
    assert any("Автор 2: email взят у автора 1" in w for w in warnings)
    assert any("Автор 3: email взят у автора" in w for w in warnings)


def test_fill_missing_emails_from_next_when_no_previous():
    authors = [
        _author(last_ru="А", first_ru="А", email=""),
        _author(last_ru="Б", first_ru="Б", email="second@x.ru"),
    ]
    warnings = fill_missing_emails_from_neighbors(authors)
    assert authors[0].email == "second@x.ru"
    assert any("Автор 1: email взят у автора 2" in w for w in warnings)


def test_article_authors_neighbor_email_makes_writable():
    article = Article(
        language="ru_RU",
        authors=[
            _author(last_ru="Флинт", first_ru="М.", email="m_flint@ocean.ru"),
            _author(last_ru="Суханова", first_ru="И.", email=""),
        ],
    )
    statuses, warnings = validate_article_authors(article)
    assert statuses[0].writable and statuses[1].writable
    assert article.authors[1].email == "m_flint@ocean.ru"
    assert any("email взят у автора" in w for w in warnings)


def test_duplicate_email_both_writable():
    authors = [
        _author(last_ru="А", first_ru="А", email="same@x.ru"),
        _author(last_ru="Б", first_ru="Б", email="same@x.ru"),
    ]
    statuses = validate_authors(authors, required_locales=["ru_RU"])
    assert statuses[0].writable and statuses[1].writable


def test_bad_orcid_writable_but_orcid_not_ok():
    a = _author(last_ru="Иванов", first_ru="В.", orcid="bad-orcid")
    st = validate_authors([a], required_locales=["ru_RU"])[0]
    assert st.writable is True
    assert st.orcid_ok is False


def test_duplicate_orcid_omitted_for_all():
    oid = "0000-0001-2345-6789"
    authors = [
        _author(last_ru="А", first_ru="А", email="a@x.ru", orcid=oid),
        _author(last_ru="Б", first_ru="Б", email="b@x.ru", orcid=oid),
        _author(
            last_ru="В",
            first_ru="В",
            email="c@x.ru",
            orcid="0000-0002-1111-2222",
        ),
    ]
    statuses = validate_authors(authors, required_locales=["ru_RU"])
    assert statuses[0].writable and not statuses[0].orcid_ok
    assert statuses[1].writable and not statuses[1].orcid_ok
    assert statuses[2].writable and statuses[2].orcid_ok


def test_unique_orcid_ok():
    a = _author(last_ru="Иванов", first_ru="В.", orcid="0000-0001-2345-6789")
    st = validate_authors([a], required_locales=["ru_RU"])[0]
    assert st.writable and st.orcid_ok


def test_required_locales_heuristic_en_only_authors():
    article = Article(
        authors=[_author(last_en="Smith", first_en="J.", email="s@x.ru")],
    )
    assert required_locales_for_article(article) == ["en_US"]


def test_planner_emits_platform_author_id_bind():
    xml = Article(
        language="ru_RU",
        authors=[
            _author(last_ru="Иванов", first_ru="В.", email="ok@x.ru"),
            _author(last_ru="Петров", first_ru="П.", email="p@x.ru"),
        ],
    )
    plat = Article(
        authors=[
            Author(
                surnames={"ru_RU": "Иванов"},
                given={"ru_RU": "В."},
                email="ok@x.ru",
                platform_author_id="10",
            ),
        ]
    )
    changes, _ = _author_field_changes(
        xml,
        plat,
        ["ru_RU", "en_US"],
        allow_clear=False,
        enabled=True,
        default_locale="ru_RU",
    )
    bind0 = next(c for c in changes if c.field == "authors.0.platformAuthorId")
    bind1 = next(c for c in changes if c.field == "authors.1.platformAuthorId")
    assert bind0.enabled and bind0.new == "10"
    assert bind1.enabled and bind1.new == ""
    assert any(c.field == "authors.create" and c.enabled for c in changes)


def test_planner_skips_non_writable_and_keeps_matched_slot():
    xml = Article(
        language="ru_RU",
        authors=[
            _author(last_ru="Иванов", first_ru="В.", email="ok@x.ru"),
            _author(email=""),  # без ФИО — не пишем (email возьмётся у соседа)
        ],
    )
    plat = Article(
        authors=[
            Author(
                surnames={"ru_RU": "Иванов"},
                given={"ru_RU": "В."},
                email="ok@x.ru",
                platform_author_id="10",
            ),
            Author(
                surnames={"ru_RU": "Старый"},
                given={"ru_RU": "С."},
                email="old@x.ru",
                platform_author_id="20",
            ),
            Author(
                surnames={"ru_RU": "Лишний"},
                given={"ru_RU": "Л."},
                email="extra@x.ru",
                platform_author_id="30",
            ),
        ]
    )
    # authors.1 non-writable; слот 20 matched по индексу — не удалять; 30 — delete
    changes, warnings = _author_field_changes(
        xml,
        plat,
        ["ru_RU", "en_US"],
        allow_clear=False,
        enabled=True,
        default_locale="ru_RU",
    )
    assert any("не будет записан" in w for w in warnings)
    enabled_author_fields = [
        c.field
        for c in changes
        if c.enabled and c.field.startswith("authors.1.")
    ]
    assert enabled_author_fields == []
    delete = next(c for c in changes if c.field == "authors.delete")
    assert "30" in delete.new
    assert "20" not in delete.new.split("|", 1)[-1]
    assert "10" not in delete.new.split("|", 1)[-1]


def test_planner_en_fill_enables_ru_update():
    xml = Article(
        language="en_US",
        authors=[_author(last_en="Smith", first_en="J.", email="s@x.ru")],
    )
    plat = Article(authors=[])
    changes, warnings = _author_field_changes(
        xml,
        plat,
        ["ru_RU", "en_US"],
        allow_clear=False,
        enabled=True,
        default_locale="ru_RU",
    )
    assert any("копией с английского" in w for w in warnings)
    ru_last = next(
        c
        for c in changes
        if c.field == "authors.0.lastName.ru_RU" and c.action == ChangeAction.UPDATE
    )
    assert ru_last.new == "Smith"
    assert ru_last.enabled is True
