"""Обязательные поля авторов, валидация email/ORCID, EN→RU fill."""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from bs4 import BeautifulSoup

from ipsas.modules.eng_metadata.forms import normalize_orcid
from ipsas.modules.future_issue_update.models import Article, Author
from ipsas.modules.issue_metadata.validators import validate_email, validate_orcid

_ORCID_URL_RE = re.compile(
    r"^(?:https?://)?(?:www\.)?orcid\.org/+",
    re.IGNORECASE,
)

# OJS требует телефон в международном формате; в XML его нет.
PLACEHOLDER_PHONE = "+70000000000"
_PHONE_DIGITS_RE = re.compile(r"\d+")
_INTL_PHONE_RE = re.compile(r"^\+\d{10,15}$")


def is_valid_intl_phone(raw: str | None) -> bool:
    """Уже корректный международный телефон ``+`` и 10–15 цифр."""
    text = (raw or "").strip()
    if not text.startswith("+"):
        return False
    digits = "".join(_PHONE_DIGITS_RE.findall(text))
    return bool(_INTL_PHONE_RE.match("+" + digits))


def normalize_platform_phone(raw: str | None) -> str:
    """Привести телефон к международному виду; если нельзя — заглушка.

    Использовать только когда поле на форме обязательное и без
    корректного значения сохранение падает.
    """
    text = (raw or "").strip()
    digits = "".join(_PHONE_DIGITS_RE.findall(text))
    if not digits:
        return PLACEHOLDER_PHONE

    if text.startswith("+"):
        candidate = "+" + digits
        if _INTL_PHONE_RE.match(candidate):
            return candidate
        return PLACEHOLDER_PHONE

    if len(digits) == 11 and digits[0] == "8":
        candidate = "+7" + digits[1:]
    elif len(digits) == 11 and digits[0] == "7":
        candidate = "+7" + digits[1:]
    elif len(digits) == 10:
        candidate = "+7" + digits
    else:
        candidate = "+" + digits

    if _INTL_PHONE_RE.match(candidate):
        return candidate
    return PLACEHOLDER_PHONE


def ensure_required_author_phone(raw: str | None) -> str:
    """Если значение уже ок — вернуть канон; иначе нормализовать или заглушку."""
    if is_valid_intl_phone(raw):
        digits = "".join(_PHONE_DIGITS_RE.findall(raw or ""))
        return "+" + digits
    return normalize_platform_phone(raw)


def is_author_phone_required(html: str) -> bool:
    """True, если в HTML формы телефон автора отмечен как обязательный (span.req / required)."""
    if not html:
        return False
    soup = BeautifulSoup(html, "html.parser")
    # <label …>Телефон<span class="req">
    for label in soup.find_all("label"):
        text = label.get_text(" ", strip=True).casefold()
        if "телефон" not in text and "phone" not in text:
            continue
        if label.find(class_=re.compile(r"\breq\b", re.I)):
            return True
        if label.find("span", class_="req"):
            return True
    # input authors[N][phone] required / aria-required
    for node in soup.find_all(["input", "textarea"]):
        name = str(node.get("name") or "")
        if not re.fullmatch(r"authors\[\d+]\[phone]", name, re.I):
            continue
        if node.has_attr("required") or str(node.get("aria-required") or "").lower() in {
            "true",
            "1",
        }:
            return True
    # Запасной эвристический поиск в сыром HTML (label+req рядом с phone)
    if re.search(
        r"телефон[\s\S]{0,120}class=\"req\"|authors-\d+-phone[\s\S]{0,80}class=\"req\"",
        html,
        re.I,
    ):
        return True
    return False


def canon_orcid(value: str | None) -> str:
    """Канон ORCID для сравнения уникальности; пустая строка если нет."""
    normalized = normalize_orcid(value)
    if not normalized:
        return ""
    # normalize_orcid может вернуть «как есть» без полного id — для uniqueness
    cleaned = _ORCID_URL_RE.sub("", str(normalized)).strip().strip("/").upper()
    return cleaned


def fill_missing_ru_from_en(author: Author) -> bool:
    """Скопировать пустые ru_RU ФИО из en_US. Обратное не делать.

    Returns:
        True если хотя бы одно поле скопировано.
    """
    changed = False
    for attr in ("surnames", "given", "middle"):
        mapping: dict[str, str] = getattr(author, attr)
        en = (mapping.get("en_US") or "").strip()
        ru = (mapping.get("ru_RU") or "").strip()
        if en and not ru:
            mapping["ru_RU"] = mapping.get("en_US") or en
            changed = True
    return changed


def fill_authors_ru_from_en(authors: list[Author]) -> int:
    """Применить EN→RU ко всем авторам. Возвращает число затронутых авторов."""
    return sum(1 for a in authors if fill_missing_ru_from_en(a))


def fill_missing_emails_from_neighbors(authors: list[Author]) -> list[str]:
    """Пустой email ← ближайший сосед в статье, у кого email есть.

    Сначала ищем назад (предыдущий индекс), иначе вперёд. Несколько проходов
    заполняют цепочки. Повтор email в статье допускается.

    Returns:
        Предупреждения вида «Автор N: email взят у автора M».
    """
    warnings: list[str] = []
    if not authors:
        return warnings

    # Пока есть кому копировать — заполняем по одному за проход
    changed = True
    while changed:
        changed = False
        for i, author in enumerate(authors):
            if (author.email or "").strip():
                continue
            source_idx: int | None = None
            for j in range(i - 1, -1, -1):
                if (authors[j].email or "").strip():
                    source_idx = j
                    break
            if source_idx is None:
                for j in range(i + 1, len(authors)):
                    if (authors[j].email or "").strip():
                        source_idx = j
                        break
            if source_idx is None:
                continue
            author.email = (authors[source_idx].email or "").strip()
            warnings.append(
                f"Автор {i + 1}: email взят у автора {source_idx + 1}"
            )
            changed = True
    return warnings


def required_locales_for_article(article: Article, default_locale: str = "ru_RU") -> list[str]:
    """Обязательная локаль ФИО по языку статьи (обычно один элемент)."""
    lang = (article.language or "").strip()
    if lang in {"en_US", "en", "ENG", "eng"}:
        return ["en_US"]
    if lang in {"ru_RU", "ru", "RUS", "rus"}:
        return ["ru_RU"]
    if lang:
        # уже OJS-локаль или иное
        if lang.startswith("en"):
            return ["en_US"]
        if lang.startswith("ru"):
            return ["ru_RU"]

    # Эвристика: только английские ФИО у авторов
    has_en = False
    has_ru = False
    for author in article.authors:
        if (author.surnames.get("en_US") or "").strip() or (
            author.given.get("en_US") or ""
        ).strip():
            has_en = True
        if (author.surnames.get("ru_RU") or "").strip() or (
            author.given.get("ru_RU") or ""
        ).strip():
            has_ru = True
    if has_en and not has_ru:
        return ["en_US"]

    title_langs = [k for k, v in article.titles.values.items() if (v or "").strip()]
    if title_langs == ["en_US"] or (
        title_langs and all(t.startswith("en") for t in title_langs)
    ):
        return ["en_US"]

    return [default_locale if default_locale else "ru_RU"]


def _name_present(author: Author, locale: str) -> bool:
    last = (author.surnames.get(locale) or "").strip()
    given = (author.given.get(locale) or "").strip()
    return bool(last and given)


@dataclass
class AuthorWriteStatus:
    """Результат проверки одного XML-автора."""

    index: int
    writable: bool = True
    orcid_ok: bool = True
    reasons: list[str] = field(default_factory=list)
    orcid_reasons: list[str] = field(default_factory=list)

    @property
    def warnings(self) -> list[str]:
        n = self.index + 1
        out: list[str] = []
        if not self.writable and self.reasons:
            out.append(f"Автор {n}: не будет записан — {'; '.join(self.reasons)}")
        elif self.orcid_reasons:
            out.append(
                f"Автор {n}: ORCID не будет записан — {'; '.join(self.orcid_reasons)}"
            )
        return out


def validate_authors(
    authors: list[Author],
    *,
    required_locales: list[str],
) -> list[AuthorWriteStatus]:
    """Проверить обязательные поля, email, ORCID (формат + дубли в статье)."""
    statuses = [
        AuthorWriteStatus(index=i) for i in range(len(authors))
    ]

    # ORCID duplicates: значение → индексы
    orcid_owners: dict[str, list[int]] = {}
    for i, author in enumerate(authors):
        key = canon_orcid(author.orcid)
        if key:
            orcid_owners.setdefault(key, []).append(i)
    duplicated_orcids = {k for k, idxs in orcid_owners.items() if len(idxs) >= 2}

    for i, author in enumerate(authors):
        st = statuses[i]
        for loc in required_locales:
            if not _name_present(author, loc):
                label = "ru" if loc.startswith("ru") else "en" if loc.startswith("en") else loc
                st.writable = False
                st.reasons.append(f"нет фамилии/имени ({label})")

        email = (author.email or "").strip()
        if not email:
            st.writable = False
            st.reasons.append("нет email")
        else:
            err = validate_email(email)
            if err:
                st.writable = False
                st.reasons.append("некорректный email")

        raw_orcid = (author.orcid or "").strip()
        if not raw_orcid:
            continue
        key = canon_orcid(raw_orcid)
        orcid_err = validate_orcid(raw_orcid)
        # validate_orcid принимает URL-форму; если только id — тоже ок через RE
        if orcid_err and key:
            # Попробовать канон без URL
            orcid_err = validate_orcid(key) if key else orcid_err
        if orcid_err:
            st.orcid_ok = False
            st.orcid_reasons.append("некорректный формат")
        elif key in duplicated_orcids:
            st.orcid_ok = False
            st.orcid_reasons.append("повторяется у других авторов статьи")

    return statuses


def validate_article_authors(
    article: Article,
    *,
    default_locale: str = "ru_RU",
    fill_ru_from_en: bool = True,
) -> tuple[list[AuthorWriteStatus], list[str]]:
    """Fill EN→RU (опционально), определить локали, провалидировать.

    Returns:
        (statuses, flat warnings)
    """
    if fill_ru_from_en:
        n = fill_authors_ru_from_en(article.authors)
        extra: list[str] = []
        if n:
            extra.append(
                f"У {n} авторов пустые русские ФИО заполнены копией с английского"
            )
    else:
        extra = []
    extra.extend(fill_missing_emails_from_neighbors(article.authors))
    locales = required_locales_for_article(article, default_locale=default_locale)
    statuses = validate_authors(article.authors, required_locales=locales)
    warnings = list(extra)
    for st in statuses:
        warnings.extend(st.warnings)
    return statuses, warnings


def author_from_plan_overlay(overlay: dict) -> Author:
    """Собрать Author из FieldChange overlay authors.N.* (по .new)."""

    def _new(suffix: str) -> str:
        for key, change in overlay.items():
            if key.endswith(suffix):
                return (getattr(change, "new", None) or "").strip()
        return ""

    return Author(
        surnames={
            "ru_RU": _new(".lastName.ru_RU"),
            "en_US": _new(".lastName.en_US"),
        },
        given={
            "ru_RU": _new(".firstName.ru_RU"),
            "en_US": _new(".firstName.en_US"),
        },
        middle={
            "ru_RU": _new(".middleName.ru_RU"),
            "en_US": _new(".middleName.en_US"),
        },
        email=_new(".email"),
        orcid=_new(".orcid"),
    )


def strip_orcid_from_overlay(overlay: dict) -> dict:
    """Убрать authors.N.orcid из overlay (не писать в форму)."""
    return {
        key: change
        for key, change in overlay.items()
        if not key.endswith(".orcid")
    }
