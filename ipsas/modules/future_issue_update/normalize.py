"""Normalization helpers for matching XML and platform metadata."""

from __future__ import annotations

import html
import re
import unicodedata
from typing import Iterable

_PUNCT_RE = re.compile(r"[^\w\s]+", re.UNICODE)
_SPACE_RE = re.compile(r"\s+")
_DASH_RE = re.compile(r"[\u2010-\u2015\u2212‒–—―−-]+")
_QUOTE_RE = re.compile(r"[«»„“”\"'`′″]+")
_HTML_RE = re.compile(r"<[^>]+>")
_BLOCK_HTML_RE = re.compile(r"</?(?:p|div|br|span)[^>]*>", re.I)
_INLINE_TAG_RE = re.compile(r"</?(?:sub|sup|i|b|em|strong)\b[^>]*>", re.I)
_INITIALS_SPLIT = re.compile(r"[\s.]+")

_RU_LAT = {
    "а": "a",
    "б": "b",
    "в": "v",
    "г": "g",
    "д": "d",
    "е": "e",
    "ё": "e",
    "ж": "zh",
    "з": "z",
    "и": "i",
    "й": "y",
    "к": "k",
    "л": "l",
    "м": "m",
    "н": "n",
    "о": "o",
    "п": "p",
    "р": "r",
    "с": "s",
    "т": "t",
    "у": "u",
    "ф": "f",
    "х": "kh",
    "ц": "ts",
    "ч": "ch",
    "ш": "sh",
    "щ": "shch",
    "ъ": "",
    "ы": "y",
    "ь": "",
    "э": "e",
    "ю": "yu",
    "я": "ya",
}


def strip_html(value: str | None) -> str:
    if not value:
        return ""
    text = html.unescape(value)
    text = re.sub(r"</?(?:sub|sup|i|b|em|strong)[^>]*>", "", text, flags=re.I)
    text = _HTML_RE.sub(" ", text)
    return collapse_ws(text)


def flatten_inline_markup(value: str | None) -> str:
    """Plain text without tags; formulas stay compact (Fe63.5Ni)."""
    return strip_html(preserve_inline_markup(value))


# Newline + pretty-print indent. A single space after the break is a word
# separator (``</sub>\\n в пленках``) and must be kept.
_PRETTY_BREAK = r"(?:\r\n|\n|\r)(?:[ \t]{2,}|\t[ \t]*)?"


def preserve_inline_markup(value: str | None) -> str:
    """Keep sub/sup/i/b tags; drop XML pretty-print breaks around formulas.

    ``Fe\\n<sub>63.5</sub>\\nNi`` becomes ``Fe<sub>63.5</sub>Ni``.
    Ordinary spaces after a formula stay: ``W<sub>0.25</sub> в`` is unchanged.
    """
    if not value:
        return ""
    text = html.unescape(value)
    text = re.sub(_PRETTY_BREAK + r"(?=<(?:sub|sup)\b)", "", text, flags=re.I)
    text = re.sub(r"(<(?:sub|sup)\b[^>]*>)" + _PRETTY_BREAK, r"\1", text, flags=re.I)
    text = re.sub(_PRETTY_BREAK + r"(</(?:sub|sup)>)", r"\1", text, flags=re.I)
    text = re.sub(r"(</(?:sub|sup)>)" + _PRETTY_BREAK, r"\1", text, flags=re.I)
    text = re.sub(r"(<(?:sub|sup)\b[^>]*>)\s+(?=[\w.])", r"\1", text, flags=re.I)
    text = re.sub(r"(?<=[\w.])\s+(</(?:sub|sup)>)", r"\1", text, flags=re.I)
    return collapse_ws(text)


def comparable_rich_text(value: str | None) -> str:
    """Compare rich fields: ignore <p>/<br>, keep <sub>/<sup>."""
    text = html.unescape(value or "")
    text = _BLOCK_HTML_RE.sub(" ", text)
    return collapse_ws(text)


def has_inline_markup(value: str | None) -> bool:
    return bool(_INLINE_TAG_RE.search(value or ""))


def collapse_ws(value: str) -> str:
    return _SPACE_RE.sub(" ", value).strip()


def normalize_text(value: str | None) -> str:
    if not value:
        return ""
    text = strip_html(value)
    text = unicodedata.normalize("NFKC", text)
    text = text.replace("ё", "е").replace("Ё", "Е")
    text = _QUOTE_RE.sub(" ", text)
    text = _DASH_RE.sub("-", text)
    text = text.casefold()
    text = _PUNCT_RE.sub(" ", text)
    return collapse_ws(text)


def normalize_doi(value: str | None) -> str:
    if not value:
        return ""
    text = value.strip()
    text = re.sub(r"^https?://(?:dx\.)?doi\.org/", "", text, flags=re.I)
    text = text.replace("https://doi.org/", "")
    return collapse_ws(text).rstrip(".").casefold()


def parse_pages(value: str | None) -> tuple[int | None, int | None, str]:
    if not value:
        return None, None, ""
    raw = _DASH_RE.sub("-", strip_html(value))
    raw = collapse_ws(raw).replace(" ", "")
    nums = re.findall(r"\d+", raw)
    if not nums:
        return None, None, raw
    start = int(nums[0])
    end = int(nums[-1]) if len(nums) > 1 else start
    canonical = f"{start}-{end}" if end != start else str(start)
    return start, end, canonical


def page_span(start: int | None, end: int | None) -> int | None:
    if start is None or end is None:
        return None
    return max(1, end - start + 1)


def split_initials(value: str | None) -> tuple[str, str]:
    """Split RINC initials 'Л. И.' into firstName / middleName for the platform."""
    text = collapse_ws(value or "")
    if not text:
        return "", ""
    parts = [part for part in re.split(r"[\s.]+", text) if part]
    if not parts:
        return "", ""
    first = f"{parts[0]}."
    middle = f"{parts[1]}." if len(parts) > 1 else ""
    return first, middle


def normalize_initials(value: str | None) -> str:
    if not value:
        return ""
    text = unicodedata.normalize("NFKC", value)
    text = text.replace("ё", "е").replace("Ё", "Е")
    parts = [p for p in _INITIALS_SPLIT.split(text) if p]
    letters: list[str] = []
    for part in parts:
        if not part:
            continue
        letters.append(part[0].casefold())
    return "".join(letters)


def normalize_surname(value: str | None) -> str:
    return normalize_text(value)


def transliterate_ru(value: str | None) -> str:
    if not value:
        return ""
    text = normalize_text(value)
    return "".join(_RU_LAT.get(ch, ch) for ch in text)


def token_set(value: str | None) -> set[str]:
    norm = normalize_text(value)
    if not norm:
        return set()
    return {tok for tok in norm.split(" ") if tok}


def jaccard(a: Iterable[str], b: Iterable[str]) -> float:
    set_a, set_b = set(a), set(b)
    if not set_a and not set_b:
        return 1.0
    if not set_a or not set_b:
        return 0.0
    return len(set_a & set_b) / len(set_a | set_b)


def sequence_ratio(a: str | None, b: str | None) -> float:
    from difflib import SequenceMatcher

    na, nb = normalize_text(a), normalize_text(b)
    if not na and not nb:
        return 1.0
    if not na or not nb:
        return 0.0
    return SequenceMatcher(None, na, nb).ratio()


def iso_date(value: str | None) -> str:
    """Convert 19.02.2026 / 2026-02-19 to ISO YYYY-MM-DD."""
    if not value:
        return ""
    text = collapse_ws(value)
    m = re.search(r"(\d{4})-(\d{2})-(\d{2})", text)
    if m:
        return f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
    m = re.search(r"(\d{1,2})[.](\d{1,2})[.](\d{4})", text)
    if m:
        return f"{m.group(3)}-{int(m.group(2)):02d}-{int(m.group(1)):02d}"
    return text


def split_keywords(raw: str) -> list[str]:
    """Split a keyword string on semicolons or commas."""
    text = collapse_ws(raw)
    if not text:
        return []
    if ";" in text:
        parts = text.split(";")
    elif "," in text:
        parts = text.split(",")
    else:
        parts = [text]
    return [collapse_ws(part) for part in parts if collapse_ws(part)]


def join_keywords(keywords: list[str] | None) -> str:
    """Join keywords for the platform subject field (semicolon-separated)."""
    if not keywords:
        return ""
    return "; ".join(collapse_ws(item) for item in keywords if collapse_ws(item))
