"""Presentation helpers for the matching review UI."""

from __future__ import annotations

from dataclasses import dataclass

from ipsas.modules.future_issue_update.config import load_config
from ipsas.modules.future_issue_update.matching import rank_candidates
from ipsas.modules.future_issue_update.models import (
    Article,
    ArticlePlan,
    ChangeAction,
    Decision,
    FeatureResult,
    FieldChange,
    Issue,
    MatchCandidate,
    MatchStatus,
)
from ipsas.modules.future_issue_update.normalize import strip_html

STATUS_LABELS = {
    MatchStatus.DEFINITE: "Однозначное соответствие",
    MatchStatus.PROBABLE: "Требует проверки",
    MatchStatus.CONFLICT: "Конфликт",
    MatchStatus.UNMATCHED: "Соответствие не найдено",
}

ACTION_LABELS = {
    "update": "Обновить",
    "keep": "Без изменений",
    "skip_missing_in_xml": "Пропустить: в XML пусто",
    "clear_if_allowed": "Очистить",
}

# Группы полей на предпросмотре dry-run (порядок = отображение).
PLAN_FIELD_GROUPS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("title", "Название", ("title.",)),
    ("abstract", "Аннотация", ("abstract.",)),
    ("keywords", "Ключевые слова", ("keywords.",)),
    ("citations", "Списки литературы", ("citations", "citations.")),
    ("funding", "Финансирование", ("funding.",)),
    ("authors", "Авторы", ("authors.", "authors")),
    ("other", "Прочее", ()),  # pages, doi, udk, dates…
)

DECISION_LABELS = {
    "auto": "Предложено системой",
    "confirm": "Подтверждено",
    "manual": "Выбрано вручную",
    "reject": "Связь снята",
    "exclude": "Исключена",
}

FEATURE_LABELS = {
    "doi": "DOI",
    "pages": "Страницы",
    "title": "Название",
    "authors": "Авторы",
    "author_count": "Число авторов",
    "section": "Раздел",
    "sequence": "Порядок в выпуске",
}
NEUTRAL_FEATURES = {"doi", "sequence"}
COMPACT_FEATURES = ("pages", "title", "authors", "section", "doi")
LANG_LABELS = {
    "ru_RU": "рус.",
    "RUS": "рус.",
    "en_US": "англ.",
    "ENG": "англ.",
}


@dataclass
class FeaturePill:
    kind: str
    text: str


@dataclass
class FormulaRow:
    label: str
    kind: str
    text: str
    weight: str


@dataclass
class CandidateView:
    platform_id: str
    title: str
    pages: str
    authors: str
    score_pct: int
    taken_by: int | None


@dataclass
class RowView:
    xml: Article
    plat: Article | None
    match: MatchCandidate
    status_label: str
    decision_label: str
    tone: str
    filter_key: str
    pills: list[FeaturePill]
    formula: list[FormulaRow]
    candidates: list[CandidateView]
    short_xml_title: str
    short_plat_title: str
    xml_authors_n: int
    plat_authors_n: int
    xml_authors_line: str
    plat_authors_line: str
    xml_pdf: str
    plat_pdf: str
    pdf_attachable: bool
    pdf_checked: bool
    pdf_hint: str
    score_pct: int
    linked_id: str
    blocking: bool
    will_update: bool


def _short(title: str, limit: int = 88) -> str:
    text = strip_html(title)
    if len(text) <= limit:
        return text
    return text[: limit - 1].rstrip() + "…"


def _pct(score: float) -> int:
    return int(round(max(0.0, min(1.0, score)) * 100))


def _authors_line(article: Article | None, limit: int | None = None) -> str:
    if article is None:
        return ""
    names = article.author_surnames
    if not names:
        return "без авторов"
    if limit is not None and len(names) > limit:
        return ", ".join(names[:limit]) + "…"
    return ", ".join(names)


def _field_group_id(field: str) -> str:
    for group_id, _label, prefixes in PLAN_FIELD_GROUPS:
        if group_id == "other":
            continue
        for prefix in prefixes:
            if field == prefix.rstrip(".") or field.startswith(prefix):
                return group_id
    return "other"


@dataclass
class PlanGroupPill:
    group_id: str
    label: str
    kind: str  # ok | warn | neutral
    text: str


def plan_group_pills(plan: ArticlePlan) -> list[PlanGroupPill]:
    """Краткие статусы групп полей для карточки предпросмотра."""
    by_group: dict[str, list[FieldChange]] = {gid: [] for gid, _l, _p in PLAN_FIELD_GROUPS}
    for ch in plan.changes:
        by_group.setdefault(_field_group_id(ch.field), []).append(ch)

    pills: list[PlanGroupPill] = []
    for group_id, label, _prefixes in PLAN_FIELD_GROUPS:
        items = by_group.get(group_id) or []
        if not items:
            continue
        updating = [
            c
            for c in items
            if c.enabled
            and c.action == ChangeAction.UPDATE
            and not c.field.endswith(".platformAuthorId")
        ]
        if updating:
            pills.append(
                PlanGroupPill(
                    group_id=group_id,
                    label=label,
                    kind="warn",
                    text=f"{label} · обновить ({len(updating)})",
                )
            )
        else:
            pills.append(
                PlanGroupPill(
                    group_id=group_id,
                    label=label,
                    kind="ok",
                    text=f"{label} · совпадает",
                )
            )
    return pills


def plan_table_changes(plan: ArticlePlan) -> list[FieldChange]:
    """Строки таблицы dry-run: обновления + совпадающие мета-поля (чтобы были видны)."""
    meta_keep_prefixes = ("title.", "abstract.", "keywords.", "citations", "funding.")
    out: list[FieldChange] = []
    seen: set[str] = set()
    for ch in plan.changes:
        if ch.field.endswith(".platformAuthorId"):
            continue
        show_update = ch.enabled and ch.action == ChangeAction.UPDATE
        show_keep = ch.action == ChangeAction.KEEP and any(
            ch.field == p.rstrip(".") or ch.field.startswith(p)
            for p in meta_keep_prefixes
        )
        if not (show_update or show_keep):
            continue
        if ch.field in seen:
            continue
        seen.add(ch.field)
        out.append(ch)
    # Стабильный порядок: сначала мета-группы, потом авторы/прочее
    order = {gid: i for i, (gid, _l, _p) in enumerate(PLAN_FIELD_GROUPS)}

    def _sort_key(ch: FieldChange) -> tuple[int, str]:
        return (order.get(_field_group_id(ch.field), 99), ch.field)

    return sorted(out, key=_sort_key)


def abstract_preview(article: Article | None, *, limit: int = 220) -> dict[str, str]:
    """Краткий и полный текст аннотации для UI (свёртка / раскрытие)."""
    if article is None:
        return {"short": "", "full": "", "lang": ""}
    full = ""
    lang = ""
    for key in ("ru_RU", "RUS", "en_US", "ENG"):
        value = strip_html(article.abstracts.get(key, "")).strip()
        if value:
            full = value
            lang = key
            break
    if not full:
        full = strip_html(article.abstracts.any()).strip()
    short = full if len(full) <= limit else full[: limit - 1].rstrip() + "…"
    return {"short": short, "full": full, "lang": lang}


def humanize_detail(feat: FeatureResult) -> str:
    label = FEATURE_LABELS.get(feat.name, feat.name)
    pct = _pct(feat.score)
    if feat.name == "authors":
        return f"{label} совпадают на {pct}%"
    if feat.name == "title":
        return f"{label} совпадает на {pct}%"
    if feat.name == "pages":
        if feat.matched:
            return "Страницы совпадают"
        return feat.detail or "Страницы различаются"
    if feat.name == "section":
        if feat.matched:
            return "Раздел совпадает"
        if "не задан" in feat.detail:
            return "Раздел не задан"
        return "Раздел различается"
    if feat.name == "doi":
        if feat.matched:
            return "DOI совпадает"
        if feat.detail == "нет на платформе":
            return "DOI есть в XML, на платформе поле пустое"
        if feat.detail == "нет в XML":
            return "DOI есть на платформе, в XML нет"
        if "≠" in feat.detail:
            return "DOI различается"
        return "DOI отсутствует"
    if feat.name == "author_count":
        return feat.detail.replace("vs", "против")
    if feat.name == "sequence":
        return feat.detail.replace("vs", "против")
    detail = feat.detail
    for code, ru in LANG_LABELS.items():
        detail = detail.replace(code, ru)
    return detail


def feature_pills(features: list[FeatureResult]) -> list[FeaturePill]:
    by_name = {feat.name: feat for feat in features}
    pills: list[FeaturePill] = []
    for name in COMPACT_FEATURES:
        feat = by_name.get(name)
        if feat is None:
            continue
        label = FEATURE_LABELS.get(feat.name, feat.name)
        if feat.name in NEUTRAL_FEATURES and not feat.matched:
            if feat.name == "doi":
                if feat.detail == "нет на платформе":
                    text = "○ DOI на платформе не задан"
                elif feat.detail == "нет в XML":
                    text = "○ DOI нет в XML"
                elif "≠" in feat.detail:
                    text = "○ DOI различается"
                else:
                    text = "○ DOI отсутствует"
            else:
                text = f"○ {label} не учитывается"
            pills.append(FeaturePill("neutral", text))
            continue
        if feat.matched and feat.score >= 0.99:
            extra = f" {_pct(feat.score)}%" if feat.name in {"title", "authors"} else ""
            if feat.name == "pages":
                pills.append(FeaturePill("ok", "✓ Страницы совпадают"))
            elif feat.name == "section":
                pills.append(FeaturePill("ok", "✓ Раздел совпадает"))
            elif feat.name == "title":
                pills.append(FeaturePill("ok", f"✓ Название — {_pct(feat.score)}%"))
            else:
                pills.append(FeaturePill("ok", f"✓ {label}{extra}"))
            continue
        if feat.matched:
            pills.append(FeaturePill("ok", f"✓ {label} — {_pct(feat.score)}%"))
            continue
        pills.append(FeaturePill("warn", f"⚠ {label} — {_pct(feat.score)}%"))
    return pills


def formula_rows(features: list[FeatureResult], weights: dict[str, float] | None = None) -> list[FormulaRow]:
    weight_map = weights or load_config().matching.weights
    rows: list[FormulaRow] = []
    for feat in features:
        if feat.name in NEUTRAL_FEATURES and not feat.matched:
            kind = "neutral"
        elif feat.matched:
            kind = "ok"
        else:
            kind = "warn"
        weight = weight_map.get(feat.name)
        weight_text = f"вес {weight:.2f}" if weight else "без веса"
        rows.append(
            FormulaRow(
                label=FEATURE_LABELS.get(feat.name, feat.name),
                kind=kind,
                text=humanize_detail(feat),
                weight=weight_text,
            )
        )
    return rows


def decision_label(match: MatchCandidate) -> str:
    if match.decision == Decision.EXCLUDE:
        return "Исключена"
    if not match.linked_platform_id:
        return "Соответствие не найдено"
    if match.user_confirmed:
        return "Подтверждено"
    if match.status == MatchStatus.DEFINITE:
        return "Ожидает подтверждения"
    if match.status == MatchStatus.PROBABLE:
        return "Требует проверки"
    if match.status == MatchStatus.CONFLICT:
        return "Конфликт"
    return "Требует решения"


def tone_for(match: MatchCandidate) -> str:
    if match.decision == Decision.EXCLUDE:
        return "gray"
    if not match.linked_platform_id:
        return "red"
    if match.user_confirmed:
        return "green"
    if match.status == MatchStatus.DEFINITE:
        return "blue"
    if match.status in {MatchStatus.PROBABLE, MatchStatus.CONFLICT}:
        return "yellow"
    return "red"


def filter_key(match: MatchCandidate) -> str:
    if match.decision == Decision.EXCLUDE:
        return "excluded"
    if match.user_confirmed and match.linked_platform_id:
        return "confirmed"
    if not match.linked_platform_id or match.status in {
        MatchStatus.PROBABLE,
        MatchStatus.CONFLICT,
        MatchStatus.UNMATCHED,
    }:
        return "attention"
    return "proposed"


def _page_sort_key(article: Article | None) -> tuple[int, int, int]:
    """Sort by starting page, then end page, then XML index."""
    if article is None:
        return (10**9, 10**9, 10**9)
    start = article.pages_from if article.pages_from is not None else 10**9
    end = article.pages_to if article.pages_to is not None else start
    idx = article.xml_index if article.xml_index is not None else 10**9
    return (start, end, idx)


def build_rows(
    xml_issue: Issue,
    platform_issue: Issue,
    matches: list[MatchCandidate],
    *,
    field_overrides: dict[tuple[int, str], bool] | None = None,
) -> list[RowView]:
    xml_by = {a.xml_index: a for a in xml_issue.articles}
    plat_by = {str(a.platform_article_id): a for a in platform_issue.articles if a.platform_article_id}
    weights = load_config().matching.weights
    overrides = field_overrides or {}
    taken: dict[str, int] = {}
    for match in matches:
        pid = match.linked_platform_id
        if pid and match.decision != Decision.EXCLUDE:
            taken[pid] = match.xml_index

    rows: list[RowView] = []
    for match in matches:
        xml = xml_by.get(match.xml_index)
        if xml is None:
            continue
        linked_id = match.linked_platform_id or ""
        plat = plat_by.get(linked_id) if linked_id else None
        ranked = rank_candidates(xml, platform_issue.articles, taken=set(taken), limit=None)
        candidates: list[CandidateView] = []
        for plat_id, score, _feats in ranked:
            other = plat_by.get(plat_id)
            if other is None:
                continue
            owner = taken.get(plat_id)
            if owner == match.xml_index:
                owner = None
            candidates.append(
                CandidateView(
                    platform_id=plat_id,
                    title=_short(other.display_title, 96),
                    pages=other.pages,
                    authors=_authors_line(other),
                    score_pct=_pct(score),
                    taken_by=owner,
                )
            )
        pdf_name = (xml.pdf_filename or "").strip()
        pdf_ok = bool(pdf_name and xml.pdf_check and xml.pdf_check.exists)
        pdf_attachable = bool(plat and match.decision != Decision.EXCLUDE and pdf_ok)
        pdf_checked = bool(overrides.get((match.xml_index, "pdf"), False))
        if not pdf_attachable:
            pdf_hint = ""
        elif plat and plat.galley_filenames:
            pdf_hint = f"на платформе уже есть: {plat.galley_filenames[0]}"
        else:
            pdf_hint = "на платформе PDF ещё нет"
        rows.append(
            RowView(
                xml=xml,
                plat=plat,
                match=match,
                status_label=STATUS_LABELS.get(match.status, match.status.value),
                decision_label=decision_label(match),
                tone=tone_for(match),
                filter_key=filter_key(match),
                pills=feature_pills(match.features),
                formula=formula_rows(match.features, weights),
                candidates=candidates,
                short_xml_title=_short(xml.display_title),
                short_plat_title=_short(plat.display_title) if plat else "",
                xml_authors_n=len(xml.authors),
                plat_authors_n=len(plat.authors) if plat else 0,
                xml_authors_line=_authors_line(xml),
                plat_authors_line=_authors_line(plat),
                xml_pdf=pdf_name or "—",
                plat_pdf=(plat.galley_filenames[0] if plat and plat.galley_filenames else "—"),
                pdf_attachable=pdf_attachable,
                pdf_checked=pdf_checked,
                pdf_hint=pdf_hint,
                score_pct=_pct(match.score),
                linked_id=linked_id,
                blocking=match.needs_resolution,
                will_update=match.will_update,
            )
        )
    rows.sort(key=lambda row: _page_sort_key(row.xml))
    return rows


def platform_only(platform_issue: Issue, matches: list[MatchCandidate]) -> list[Article]:
    used = {
        m.linked_platform_id
        for m in matches
        if m.linked_platform_id and m.decision != Decision.EXCLUDE
    }
    articles = [
        article
        for article in platform_issue.articles
        if article.platform_article_id and str(article.platform_article_id) not in used
    ]
    articles.sort(key=_page_sort_key)
    return articles


def counts(rows: list[RowView], platform_only_n: int) -> dict[str, int]:
    xml_n = len(rows)
    linked = sum(1 for row in rows if row.plat and row.match.decision != Decision.EXCLUDE)
    attention = sum(1 for row in rows if row.filter_key == "attention")
    confirmed = sum(1 for row in rows if row.filter_key == "confirmed")
    excluded = sum(1 for row in rows if row.filter_key == "excluded")
    proposed = sum(1 for row in rows if row.filter_key == "proposed")
    will_update = sum(1 for row in rows if row.will_update)
    blocking = sum(1 for row in rows if row.blocking)
    definite_pending = sum(
        1
        for row in rows
        if row.match.status == MatchStatus.DEFINITE
        and row.plat
        and not row.match.user_confirmed
        and row.match.decision != Decision.EXCLUDE
    )
    unmatched = sum(1 for row in rows if not row.linked_id and row.match.decision != Decision.EXCLUDE)
    review = sum(
        1
        for row in rows
        if row.match.decision != Decision.EXCLUDE
        and row.linked_id
        and row.match.status in {MatchStatus.PROBABLE, MatchStatus.CONFLICT}
        and not row.match.user_confirmed
    )
    return {
        "xml": xml_n,
        "platform": linked + platform_only_n,
        "linked": linked,
        "attention": attention,
        "review": review,
        "confirmed": confirmed,
        "excluded": excluded,
        "proposed": proposed,
        "will_update": will_update,
        "blocking": blocking,
        "definite_pending": definite_pending,
        "platform_only": platform_only_n,
        "unmatched": unmatched,
    }


def ru_plural(count: int, one: str, few: str, many: str) -> str:
    n = abs(count) % 100
    if 11 <= n <= 14:
        return many
    n = n % 10
    if n == 1:
        return one
    if 2 <= n <= 4:
        return few
    return many


def format_summary(stats: dict[str, int]) -> str:
    n = stats["will_update"]
    blocking = stats["blocking"]
    excluded = stats["excluded"]
    return (
        f"Будут обновлены {n} {ru_plural(n, 'статья', 'статьи', 'статей')}; "
        f"{blocking} {ru_plural(blocking, 'требует', 'требуют', 'требуют')} решения; "
        f"{excluded} {ru_plural(excluded, 'исключена', 'исключены', 'исключено')}."
    )
