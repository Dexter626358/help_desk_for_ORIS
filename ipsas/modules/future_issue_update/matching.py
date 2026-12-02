"""Multi-factor matching of XML articles to existing platform records."""

from __future__ import annotations

from ipsas.modules.future_issue_update.config import AppConfig, MatchingConfig, load_config
from ipsas.modules.future_issue_update.models import (
    Article,
    Decision,
    FeatureResult,
    MatchCandidate,
    MatchStatus,
)
from ipsas.modules.future_issue_update.normalize import (
    jaccard,
    normalize_doi,
    normalize_surname,
    sequence_ratio,
    token_set,
    transliterate_ru,
)


def _weight(cfg: MatchingConfig, name: str) -> float:
    return float(cfg.weights.get(name, 0.0))


def _doi_feature(xml: Article, plat: Article) -> FeatureResult:
    a, b = normalize_doi(xml.doi), normalize_doi(plat.doi)
    if a and not b:
        return FeatureResult("doi", 0.0, False, "нет на платформе")
    if b and not a:
        return FeatureResult("doi", 0.0, False, "нет в XML")
    if not a and not b:
        return FeatureResult("doi", 0.0, False, "нет в XML и на платформе")
    if a == b:
        return FeatureResult("doi", 1.0, True, a)
    return FeatureResult("doi", 0.0, False, f"{a} ≠ {b}")


def _pages_feature(xml: Article, plat: Article) -> FeatureResult:
    if xml.pages_from is None or plat.pages_from is None:
        return FeatureResult("pages", 0.0, False, "страницы не заданы")
    same_from = xml.pages_from == plat.pages_from
    same_to = xml.pages_to == plat.pages_to
    if same_from and same_to:
        return FeatureResult("pages", 1.0, True, plat.pages or xml.pages)
    if same_from or same_to:
        return FeatureResult(
            "pages",
            0.5,
            False,
            f"{xml.pages} ≈ {plat.pages}",
        )
    return FeatureResult("pages", 0.0, False, f"{xml.pages} ≠ {plat.pages}")


def _title_feature(xml: Article, plat: Article) -> FeatureResult:
    best = 0.0
    detail = "названия пусты"
    for lang in sorted(set(xml.titles_plain.values) | set(plat.titles_plain.values)):
        ratio = sequence_ratio(xml.titles_plain.get(lang), plat.titles_plain.get(lang))
        tokens = jaccard(
            token_set(xml.titles_plain.get(lang)),
            token_set(plat.titles_plain.get(lang)),
        )
        score = max(ratio, tokens)
        if score >= best:
            best = score
            detail = f"{lang}: {score:.2f}"
    # Cross-language: XML RUS vs platform any
    xml_any = xml.titles_plain.any()
    plat_any = plat.titles_plain.any()
    cross = max(sequence_ratio(xml_any, plat_any), jaccard(token_set(xml_any), token_set(plat_any)))
    if cross > best:
        best = cross
        detail = f"any: {best:.2f}"
    return FeatureResult("title", best, best >= 0.82, detail)


def _author_keys(article: Article) -> set[str]:
    keys: set[str] = set()
    for author in article.authors:
        for surname in author.surnames.values():
            norm = normalize_surname(surname)
            if not norm:
                continue
            keys.add(norm)
            trans = transliterate_ru(surname)
            if trans:
                keys.add(trans)
    return keys


def _authors_feature(xml: Article, plat: Article) -> FeatureResult:
    a, b = _author_keys(xml), _author_keys(plat)
    if not a and not b:
        return FeatureResult("authors", 1.0, True, "авторы отсутствуют у обеих")
    if not a or not b:
        return FeatureResult("authors", 0.0, False, "авторы только с одной стороны")
    score = jaccard(a, b)
    return FeatureResult("authors", score, score >= 0.6, f"Jaccard={score:.2f}")


def _author_count_feature(xml: Article, plat: Article) -> FeatureResult:
    n_xml, n_plat = len(xml.authors), len(plat.authors)
    if n_xml == n_plat:
        return FeatureResult("author_count", 1.0, True, str(n_xml))
    if abs(n_xml - n_plat) == 1:
        return FeatureResult("author_count", 0.5, False, f"{n_xml} vs {n_plat}")
    return FeatureResult("author_count", 0.0, False, f"{n_xml} vs {n_plat}")


def _section_feature(xml: Article, plat: Article) -> FeatureResult:
    from ipsas.modules.future_issue_update.normalize import normalize_text

    a, b = normalize_text(xml.section), normalize_text(plat.section)
    if not a or not b:
        return FeatureResult("section", 0.0, False, "раздел не задан")
    ok = a == b or a in b or b in a
    return FeatureResult("section", 1.0 if ok else 0.0, ok, f"{xml.section} / {plat.section}")


def _sequence_feature(xml: Article, plat: Article) -> FeatureResult:
    if xml.sequence == plat.sequence:
        return FeatureResult("sequence", 1.0, True, str(xml.sequence))
    if abs(xml.sequence - plat.sequence) == 1:
        return FeatureResult("sequence", 0.5, False, f"{xml.sequence} vs {plat.sequence}")
    return FeatureResult("sequence", 0.0, False, f"{xml.sequence} vs {plat.sequence}")


def pair_features(xml: Article, plat: Article, cfg: MatchingConfig) -> list[FeatureResult]:
    return [
        _doi_feature(xml, plat),
        _pages_feature(xml, plat),
        _title_feature(xml, plat),
        _authors_feature(xml, plat),
        _author_count_feature(xml, plat),
        _section_feature(xml, plat),
        _sequence_feature(xml, plat),
    ]


def pair_score(features: list[FeatureResult], cfg: MatchingConfig) -> float:
    doi = next((f for f in features if f.name == "doi"), None)
    if doi and doi.matched and doi.score >= 1.0:
        return 1.0
    weighted = 0.0
    total = 0.0
    for feat in features:
        if feat.name == "doi":
            continue
        w = _weight(cfg, feat.name)
        if w <= 0:
            continue
        weighted += w * feat.score
        total += w
    if total <= 0:
        return 0.0
    return min(1.0, weighted / total)


def _status_for(
    score: float,
    second: float | None,
    cfg: MatchingConfig,
    doi_unique: bool,
) -> MatchStatus:
    if doi_unique:
        return MatchStatus.DEFINITE
    if second is not None and (score - second) < cfg.conflict_delta and second >= cfg.probable_threshold:
        return MatchStatus.CONFLICT
    if score >= cfg.definite_threshold and (
        second is None or (score - second) >= cfg.conflict_delta
    ):
        return MatchStatus.DEFINITE
    if score >= cfg.probable_threshold:
        return MatchStatus.PROBABLE
    if score > 0 and second is not None and abs(score - second) < cfg.conflict_delta:
        return MatchStatus.CONFLICT
    return MatchStatus.UNMATCHED


def match_articles(
    xml_articles: list[Article],
    platform_articles: list[Article],
    config: AppConfig | None = None,
) -> list[MatchCandidate]:
    cfg = (config or load_config()).matching
    scores: dict[tuple[int, str], tuple[float, list[FeatureResult]]] = {}
    for xml in xml_articles:
        assert xml.xml_index is not None
        for plat in platform_articles:
            if not plat.platform_article_id:
                continue
            plat_id = str(plat.platform_article_id)
            feats = pair_features(xml, plat, cfg)
            scores[(xml.xml_index, plat_id)] = (
                pair_score(feats, cfg),
                feats,
            )

    used_platform: set[str] = set()
    used_xml: set[int] = set()
    ranked: list[tuple[float, int, str]] = []
    for (xml_idx, plat_id), (score, _) in scores.items():
        ranked.append((score, xml_idx, plat_id))
    ranked.sort(key=lambda row: (-row[0], row[1]))

    assignment: dict[int, str] = {}
    for score, xml_idx, plat_id in ranked:
        if xml_idx in used_xml or plat_id in used_platform:
            continue
        if score <= 0:
            continue
        assignment[xml_idx] = plat_id
        used_xml.add(xml_idx)
        used_platform.add(plat_id)

    result: list[MatchCandidate] = []
    for xml in xml_articles:
        assert xml.xml_index is not None
        plat_id = assignment.get(xml.xml_index)
        if plat_id is None:
            result.append(
                MatchCandidate(
                    xml_index=xml.xml_index,
                    platform_article_id=None,
                    score=0.0,
                    status=MatchStatus.UNMATCHED,
                    decision=Decision.AUTO,
                )
            )
            continue
        score, feats = scores[(xml.xml_index, plat_id)]
        others = [
            scores[(xml.xml_index, str(other.platform_article_id))][0]
            for other in platform_articles
            if other.platform_article_id
            and str(other.platform_article_id) != plat_id
            and (xml.xml_index, str(other.platform_article_id)) in scores
        ]
        second = max(others) if others else None
        doi_feat = next((f for f in feats if f.name == "doi"), None)
        doi_unique = bool(doi_feat and doi_feat.matched)
        if doi_unique:
            for other in platform_articles:
                oid = str(other.platform_article_id) if other.platform_article_id else ""
                if not oid or oid == plat_id:
                    continue
                other_doi = next(
                    (f for f in scores[(xml.xml_index, oid)][1] if f.name == "doi"),
                    None,
                )
                if other_doi and other_doi.matched:
                    doi_unique = False
                    break
        pages_feat = next((f for f in feats if f.name == "pages"), None)
        pages_unique = bool(pages_feat and pages_feat.matched and pages_feat.score >= 1.0)
        if pages_unique:
            plat_art = next(
                a for a in platform_articles if str(a.platform_article_id) == plat_id
            )
            for other in platform_articles:
                oid = str(other.platform_article_id) if other.platform_article_id else ""
                if not oid or oid == plat_id:
                    continue
                if other.pages_from == plat_art.pages_from and other.pages_to == plat_art.pages_to:
                    pages_unique = False
                    break
            if pages_unique:
                score = max(score, 0.93)
        status = _status_for(score, second, cfg, doi_unique or pages_unique)
        result.append(
            MatchCandidate(
                xml_index=xml.xml_index,
                platform_article_id=plat_id,
                score=round(score, 4),
                status=status,
                features=feats,
                decision=Decision.AUTO,
            )
        )
    return result


def rank_candidates(
    xml: Article,
    platform_articles: list[Article],
    config: AppConfig | None = None,
    *,
    taken: set[str] | None = None,
    limit: int | None = 5,
) -> list[tuple[str, float, list[FeatureResult]]]:
    """Return platform article ids ranked for one XML article."""
    cfg = (config or load_config()).matching
    taken_ids = taken or set()
    xml_id = xml.xml_index
    assert xml_id is not None
    ranked: list[tuple[str, float, list[FeatureResult]]] = []
    for plat in platform_articles:
        if not plat.platform_article_id:
            continue
        plat_id = str(plat.platform_article_id)
        feats = pair_features(xml, plat, cfg)
        score = pair_score(feats, cfg)
        pages = next((f for f in feats if f.name == "pages"), None)
        if pages and pages.matched and pages.score >= 1.0:
            score = max(score, 0.93)
        ranked.append((plat_id, round(score, 4), feats))
    ranked.sort(key=lambda row: (-row[1], row[0] in taken_ids, row[0]))
    if limit is None:
        return ranked
    return ranked[:limit]
