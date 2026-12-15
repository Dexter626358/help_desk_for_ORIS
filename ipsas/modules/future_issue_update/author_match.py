"""Сопоставление авторов XML ↔ платформа.

Кейсы:
- на платформе никого → все XML-авторы создаются;
- все есть (фамилия+имя / уникальная фамилия / email) → только обновление;
- частично → совпавшие обновляются, остальные создаются;
- один platform-автор не отдаётся двум XML-авторам.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from ipsas.modules.future_issue_update.models import Author
from ipsas.modules.future_issue_update.normalize import (
    normalize_initials,
    normalize_surname,
    normalize_text,
)


class AuthorMatchKind(str, Enum):
    EMAIL = "email"
    NAME = "name"  # фамилия + имя/инициалы
    SURNAME = "surname"  # только фамилия (если уникальна)
    INDEX = "index"  # тот же порядковый номер
    REUSE = "reuse"  # свободный слот платформы (без лишнего create)
    NONE = "none"  # создать нового


@dataclass(frozen=True)
class AuthorIdentity:
    """Нормализованные признаки для сопоставления."""

    email: str = ""
    last_ru: str = ""
    last_en: str = ""
    given_ru: str = ""
    given_en: str = ""
    initials_ru: str = ""
    initials_en: str = ""

    @classmethod
    def from_author(cls, author: Author) -> AuthorIdentity:
        given_ru = (author.given.get("ru_RU") or "").strip()
        given_en = (author.given.get("en_US") or "").strip()
        mid_ru = (author.middle.get("ru_RU") or author.initials.get("ru_RU") or "").strip()
        mid_en = (author.middle.get("en_US") or author.initials.get("en_US") or "").strip()
        return cls(
            email=(author.email or "").strip().casefold(),
            last_ru=normalize_surname(author.surnames.get("ru_RU")),
            last_en=normalize_surname(author.surnames.get("en_US")),
            given_ru=normalize_text(given_ru),
            given_en=normalize_text(given_en),
            initials_ru=normalize_initials(given_ru) or normalize_initials(mid_ru),
            initials_en=normalize_initials(given_en) or normalize_initials(mid_en),
        )

    @classmethod
    def from_form_fields(cls, fields: dict[str, str], form_idx: int) -> AuthorIdentity:
        prefix = f"authors[{form_idx}]"
        given_ru = (fields.get(f"{prefix}[firstName][ru_RU]") or "").strip()
        given_en = (fields.get(f"{prefix}[firstName][en_US]") or "").strip()
        mid_ru = (fields.get(f"{prefix}[middleName][ru_RU]") or "").strip()
        mid_en = (fields.get(f"{prefix}[middleName][en_US]") or "").strip()
        return cls(
            email=(fields.get(f"{prefix}[email]") or "").strip().casefold(),
            last_ru=normalize_surname(fields.get(f"{prefix}[lastName][ru_RU]")),
            last_en=normalize_surname(fields.get(f"{prefix}[lastName][en_US]")),
            given_ru=normalize_text(given_ru),
            given_en=normalize_text(given_en),
            initials_ru=normalize_initials(given_ru) or normalize_initials(mid_ru),
            initials_en=normalize_initials(given_en) or normalize_initials(mid_en),
        )

    @classmethod
    def from_plan_overlay(cls, overlay: dict) -> AuthorIdentity:
        """overlay: FieldChange по ключам authors.N.*"""

        def _new(suffix: str) -> str:
            for key, change in overlay.items():
                if key.endswith(suffix):
                    return (change.new or "").strip()
            return ""

        given_ru = _new(".firstName.ru_RU")
        given_en = _new(".firstName.en_US")
        mid_ru = _new(".middleName.ru_RU")
        mid_en = _new(".middleName.en_US")
        return cls(
            email=_new(".email").casefold(),
            last_ru=normalize_surname(_new(".lastName.ru_RU")),
            last_en=normalize_surname(_new(".lastName.en_US")),
            given_ru=normalize_text(given_ru),
            given_en=normalize_text(given_en),
            initials_ru=normalize_initials(given_ru) or normalize_initials(mid_ru),
            initials_en=normalize_initials(given_en) or normalize_initials(mid_en),
        )

    def last_names(self) -> set[str]:
        return {v for v in (self.last_ru, self.last_en) if v}

    def given_tokens(self) -> set[str]:
        tokens: set[str] = set()
        for value in (
            self.given_ru,
            self.given_en,
            self.initials_ru,
            self.initials_en,
        ):
            if value:
                tokens.add(value)
                tokens.add(normalize_initials(value))
        return {t for t in tokens if t}


@dataclass
class PlatformAuthorSlot:
    form_idx: int
    author_id: str
    identity: AuthorIdentity = field(default_factory=AuthorIdentity)


@dataclass(frozen=True)
class AuthorMatch:
    xml_index: int
    kind: AuthorMatchKind
    form_idx: int | None = None
    author_id: str = ""

    @property
    def needs_create(self) -> bool:
        return self.kind == AuthorMatchKind.NONE or not self.author_id


def _email_match(xml: AuthorIdentity, plat: AuthorIdentity) -> bool:
    if not (xml.email and plat.email and xml.email == plat.email):
        return False
    # При одинаковом email у нескольких — предпочитаем совпадение фамилии
    xml_last = xml.last_names()
    plat_last = plat.last_names()
    if xml_last and plat_last and not (xml_last & plat_last):
        return False
    return True


def _name_match(xml: AuthorIdentity, plat: AuthorIdentity) -> bool:
    last_ok = bool(xml.last_names() & plat.last_names())
    if not last_ok:
        return False
    xml_g = xml.given_tokens()
    plat_g = plat.given_tokens()
    if not xml_g or not plat_g:
        return False
    return bool(xml_g & plat_g)


def _surname_only_match(xml: AuthorIdentity, plat: AuthorIdentity) -> bool:
    return bool(xml.last_names() & plat.last_names())


def match_authors(
    xml_identities: list[AuthorIdentity],
    platform_slots: list[PlatformAuthorSlot],
    *,
    xml_indexes: list[int] | None = None,
    allow_index_fallback: bool = True,
    reuse_unused_slots: bool = True,
) -> list[AuthorMatch]:
    """Жадное сопоставление без дублей и лишних create.

    Порядок: фамилия+имя → уникальная фамилия → email → тот же № → свободный слот → create.
    Каждый platform-слот используется не больше одного раза.
    ``xml_indexes`` — реальные номера авторов в XML/плане (параллельно identities).
    """
    n_xml = len(xml_identities)
    if xml_indexes is None:
        xml_indexes = list(range(n_xml))
    if len(xml_indexes) != n_xml:
        raise ValueError("xml_indexes must match xml_identities length")

    results: list[AuthorMatch | None] = [None] * n_xml
    used_plat: set[int] = set()

    def _claim(xml_i: int, slot: PlatformAuthorSlot, kind: AuthorMatchKind) -> None:
        used_plat.add(slot.form_idx)
        results[xml_i] = AuthorMatch(
            xml_index=xml_i,
            kind=kind,
            form_idx=slot.form_idx,
            author_id=slot.author_id,
        )

    # 1) фамилия + имя/инициалы
    for xml_i, xml_id in enumerate(xml_identities):
        if results[xml_i] is not None:
            continue
        for slot in platform_slots:
            if slot.form_idx in used_plat or not slot.author_id:
                continue
            if _name_match(xml_id, slot.identity):
                _claim(xml_i, slot, AuthorMatchKind.NAME)
                break

    # 2) только фамилия — если ровно один свободный кандидат
    for xml_i, xml_id in enumerate(xml_identities):
        if results[xml_i] is not None:
            continue
        if not xml_id.last_names():
            continue
        candidates = [
            slot
            for slot in platform_slots
            if slot.form_idx not in used_plat
            and slot.author_id
            and _surname_only_match(xml_id, slot.identity)
        ]
        if len(candidates) == 1:
            _claim(xml_i, candidates[0], AuthorMatchKind.SURNAME)

    # 3) email (после фамилии — при коллизии email побеждает фамилия)
    for xml_i, xml_id in enumerate(xml_identities):
        if results[xml_i] is not None:
            continue
        if not xml_id.email:
            continue
        for slot in platform_slots:
            if slot.form_idx in used_plat or not slot.author_id:
                continue
            if _email_match(xml_id, slot.identity):
                _claim(xml_i, slot, AuthorMatchKind.EMAIL)
                break

    # 4) тот же порядковый номер XML, если слот ещё свободен
    if allow_index_fallback:
        for xml_i, _xml_id in enumerate(xml_identities):
            if results[xml_i] is not None:
                continue
            want_idx = xml_indexes[xml_i]
            for slot in platform_slots:
                if (
                    slot.form_idx == want_idx
                    and slot.form_idx not in used_plat
                    and slot.author_id
                ):
                    _claim(xml_i, slot, AuthorMatchKind.INDEX)
                    break

    # 5) свободные слоты платформы — переиспользуем, не создаём лишних
    if reuse_unused_slots:
        for xml_i in range(n_xml):
            if results[xml_i] is not None:
                continue
            free = [
                slot
                for slot in platform_slots
                if slot.form_idx not in used_plat and slot.author_id
            ]
            if not free:
                break
            _claim(xml_i, free[0], AuthorMatchKind.REUSE)

    # 6) остальные — создать (только если слотов не хватило)
    for xml_i in range(n_xml):
        if results[xml_i] is None:
            results[xml_i] = AuthorMatch(xml_index=xml_i, kind=AuthorMatchKind.NONE)

    return [m for m in results if m is not None]


def pair_platform_author(
    xml_authors: list[Author],
    plat_authors: list[Author],
) -> list[tuple[Author, Author | None, AuthorMatchKind]]:
    """Для планировщика: XML-автор → платформенный Author или None."""
    xml_ids = [AuthorIdentity.from_author(a) for a in xml_authors]
    slots: list[PlatformAuthorSlot] = []
    for idx, author in enumerate(plat_authors):
        if not author.platform_author_id:
            continue
        slots.append(
            PlatformAuthorSlot(
                form_idx=idx,
                author_id=str(author.platform_author_id),
                identity=AuthorIdentity.from_author(author),
            )
        )
    matches = match_authors(xml_ids, slots)
    plat_by_id = {
        str(a.platform_author_id): a for a in plat_authors if a.platform_author_id
    }
    paired: list[tuple[Author, Author | None, AuthorMatchKind]] = []
    for match in matches:
        plat = plat_by_id.get(match.author_id) if match.author_id else None
        paired.append((xml_authors[match.xml_index], plat, match.kind))
    return paired
