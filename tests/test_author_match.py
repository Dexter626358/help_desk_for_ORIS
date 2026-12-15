"""Кейсы сопоставления авторов XML ↔ платформа."""

from __future__ import annotations

from ipsas.modules.future_issue_update.author_match import (
    AuthorIdentity,
    AuthorMatchKind,
    PlatformAuthorSlot,
    match_authors,
    pair_platform_author,
)
from ipsas.modules.future_issue_update.models import Author


def _ident(
    *,
    email: str = "",
    last_ru: str = "",
    last_en: str = "",
    given_ru: str = "",
    given_en: str = "",
) -> AuthorIdentity:
    return AuthorIdentity(
        email=email.casefold(),
        last_ru=last_ru.casefold(),
        last_en=last_en.casefold(),
        given_ru=given_ru.casefold(),
        given_en=given_en.casefold(),
        initials_ru=given_ru[:1].casefold() if given_ru else "",
        initials_en=given_en[:1].casefold() if given_en else "",
    )


def _slot(idx: int, aid: str, ident: AuthorIdentity) -> PlatformAuthorSlot:
    return PlatformAuthorSlot(form_idx=idx, author_id=aid, identity=ident)


def test_no_platform_authors_all_create():
    xml = [
        _ident(email="a@x.ru", last_ru="иванов", given_ru="в"),
        _ident(email="b@x.ru", last_ru="петров", given_ru="п"),
    ]
    matches = match_authors(xml, [])
    assert len(matches) == 2
    assert all(m.kind == AuthorMatchKind.NONE for m in matches)
    assert all(m.needs_create for m in matches)


def test_all_present_by_surname_name():
    xml = [
        _ident(email="a@x.ru", last_ru="иванов", given_ru="в"),
        _ident(email="b@x.ru", last_ru="петров", given_ru="п"),
    ]
    plat = [
        _slot(0, "10", _ident(email="b@x.ru", last_ru="петров", given_ru="пётр")),
        _slot(1, "11", _ident(email="a@x.ru", last_ru="иванов", given_ru="владимир")),
    ]
    matches = match_authors(xml, plat)
    assert matches[0].kind == AuthorMatchKind.NAME
    assert matches[0].author_id == "11"
    assert matches[1].kind == AuthorMatchKind.NAME
    assert matches[1].author_id == "10"
    assert not any(m.needs_create for m in matches)


def test_surname_beats_conflicting_email():
    """Одинаковый email у разных людей — берём по фамилии, не по email."""
    xml = [
        _ident(email="shared@aari.ru", last_ru="смирнов", given_ru="а"),
        _ident(email="shared@aari.ru", last_ru="пискарев", given_ru="в"),
    ]
    plat = [
        _slot(0, "1", _ident(email="shared@aari.ru", last_ru="пискарев", given_ru="владимир")),
        _slot(1, "2", _ident(email="shared@aari.ru", last_ru="смирнов", given_ru="александр")),
    ]
    matches = match_authors(xml, plat)
    assert matches[0].author_id == "2"
    assert matches[0].kind == AuthorMatchKind.NAME
    assert matches[1].author_id == "1"
    assert matches[1].kind == AuthorMatchKind.NAME


def test_email_when_no_surname():
    xml = [_ident(email="a@x.ru")]
    plat = [_slot(0, "10", _ident(email="a@x.ru", last_ru="иванов"))]
    matches = match_authors(xml, plat)
    assert matches[0].kind == AuthorMatchKind.EMAIL
    assert matches[0].author_id == "10"


def test_partial_name_and_create():
    xml = [
        _ident(email="a@x.ru", last_ru="иванов", given_ru="в"),
        _ident(email="new@x.ru", last_ru="сидоров", given_ru="с"),
    ]
    plat = [
        _slot(0, "10", _ident(email="a@x.ru", last_ru="иванов", given_ru="в")),
    ]
    matches = match_authors(xml, plat)
    assert matches[0].kind == AuthorMatchKind.NAME
    assert matches[0].author_id == "10"
    assert matches[1].kind == AuthorMatchKind.NONE


def test_name_match_when_no_email():
    xml = [_ident(last_ru="смирнов", given_ru="а")]
    plat = [
        _slot(0, "5", _ident(last_ru="смирнов", given_ru="александр", email="")),
    ]
    matches = match_authors(xml, plat)
    assert matches[0].kind == AuthorMatchKind.NAME
    assert matches[0].author_id == "5"


def test_surname_only_if_unique():
    xml = [_ident(last_ru="уников", given_ru="")]
    plat = [
        _slot(0, "1", _ident(last_ru="уников", given_ru="иван")),
        _slot(1, "2", _ident(last_ru="другой", given_ru="пётр")),
    ]
    matches = match_authors(xml, plat)
    assert matches[0].kind == AuthorMatchKind.SURNAME
    assert matches[0].author_id == "1"


def test_surname_ambiguous_falls_to_index_or_reuse():
    xml = [_ident(last_ru="иванов", given_ru="")]
    plat = [
        _slot(0, "1", _ident(last_ru="иванов", given_ru="а")),
        _slot(1, "2", _ident(last_ru="иванов", given_ru="б")),
    ]
    matches = match_authors(xml, plat, allow_index_fallback=True)
    # без имени — surname неоднозначен; INDEX на слот 0
    assert matches[0].kind == AuthorMatchKind.INDEX
    assert matches[0].author_id == "1"


def test_unmatched_platform_not_reused_when_reuse_disabled():
    """Чужие слоты не переиспользуются — их удалит writer; XML-авторов создадут."""
    xml = [
        _ident(email="new1@x.ru", last_ru="один", given_ru="а"),
        _ident(email="new2@x.ru", last_ru="два", given_ru="б"),
    ]
    plat = [
        _slot(0, "10", _ident(email="old1@x.ru", last_ru="старый", given_ru="с")),
        _slot(1, "11", _ident(email="old2@x.ru", last_ru="другой", given_ru="д")),
    ]
    matches = match_authors(xml, plat, reuse_unused_slots=False)
    # INDEX всё ещё может взять слот 0/1 по номеру — отключим и его для этого кейса
    matches = match_authors(
        xml, plat, allow_index_fallback=False, reuse_unused_slots=False
    )
    assert all(m.needs_create for m in matches)


def test_create_only_when_not_enough_slots():
    xml = [
        _ident(email="a@x.ru", last_ru="а", given_ru="а"),
        _ident(email="b@x.ru", last_ru="б", given_ru="б"),
        _ident(email="c@x.ru", last_ru="в", given_ru="в"),
    ]
    plat = [_slot(0, "1", _ident(email="a@x.ru", last_ru="а", given_ru="а"))]
    matches = match_authors(xml, plat)
    assert matches[0].kind == AuthorMatchKind.NAME
    assert matches[1].kind == AuthorMatchKind.NONE
    assert matches[2].kind == AuthorMatchKind.NONE


def test_same_platform_author_not_used_twice():
    xml = [
        _ident(email="same@x.ru", last_ru="иванов", given_ru="а"),
        _ident(email="same@x.ru", last_ru="иванов", given_ru="а"),
    ]
    plat = [
        _slot(0, "10", _ident(email="same@x.ru", last_ru="иванов", given_ru="а")),
    ]
    matches = match_authors(xml, plat)
    assert matches[0].author_id == "10"
    assert matches[1].kind == AuthorMatchKind.NONE


def test_reordered_platform_matched_by_surname():
    """XML порядок Иванов,Смирнов,Соколов; на платформе Иванов,Соколов,Смирнов."""
    xml = [
        _ident(email="ivanov@aari.ru", last_ru="иванов", given_ru="в"),
        _ident(email="avsmir@aari.ru", last_ru="смирнов", given_ru="а"),
        _ident(email="a.sokolov.arc@gmail.com", last_ru="соколов", given_ru="а"),
    ]
    plat = [
        _slot(0, "A", _ident(email="ivanov@aari.ru", last_ru="иванов", given_ru="в")),
        _slot(1, "B", _ident(email="a.sokolov.arc@gmail.com", last_ru="соколов", given_ru="а")),
        _slot(2, "C", _ident(email="avsmir@aari.ru", last_ru="смирнов", given_ru="а")),
    ]
    matches = match_authors(xml, plat)
    assert [m.author_id for m in matches] == ["A", "C", "B"]
    assert all(m.kind == AuthorMatchKind.NAME for m in matches)


def test_pair_platform_author_helper():
    xml = [
        Author(email="a@x.ru", surnames={"ru_RU": "Иванов"}, given={"ru_RU": "В."}),
        Author(email="b@x.ru", surnames={"ru_RU": "Новый"}, given={"ru_RU": "Н."}),
    ]
    plat = [
        Author(
            email="a@x.ru",
            surnames={"ru_RU": "Иванов"},
            given={"ru_RU": "Владимир"},
            platform_author_id="99",
        ),
    ]
    paired = pair_platform_author(xml, plat)
    assert paired[0][1] is not None
    assert paired[0][2] == AuthorMatchKind.NAME
    assert paired[1][1] is None
    assert paired[1][2] == AuthorMatchKind.NONE
