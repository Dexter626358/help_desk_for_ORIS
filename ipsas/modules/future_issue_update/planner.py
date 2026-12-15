"""Build a dry-run change plan from XML vs platform articles."""

from __future__ import annotations

from ipsas.modules.future_issue_update.config import AppConfig, load_config
from ipsas.modules.future_issue_update.models import (
    Article,
    ArticlePlan,
    Author,
    ChangeAction,
    ChangePlan,
    Decision,
    FieldChange,
    Issue,
    MatchCandidate,
    PlannedRequest,
)
from ipsas.modules.future_issue_update.normalize import (
    collapse_ws,
    comparable_rich_text,
    iso_date,
    join_keywords,
    parse_pages,
)


def _platform_keyword_text(items: list[str] | None) -> str:
    """Keep the platform subject string as stored; do not re-join with commas."""
    if not items:
        return ""
    if len(items) == 1:
        return collapse_ws(items[0])
    return join_keywords(items)


def _values_equal(old: str, new: str) -> bool:
    return comparable_rich_text(old) == comparable_rich_text(new)


def _change(
    field: str,
    label: str,
    old: str,
    new: str,
    *,
    allow_clear: bool,
    enabled: bool,
    locale: str | None = None,
) -> FieldChange:
    old_s, new_s = old or "", new or ""
    if _values_equal(old_s, new_s):
        action = ChangeAction.KEEP
        enabled = False
    elif not new_s.strip():
        action = ChangeAction.CLEAR_IF_ALLOWED if allow_clear else ChangeAction.SKIP_MISSING_IN_XML
        enabled = bool(allow_clear and enabled)
    else:
        action = ChangeAction.UPDATE
    return FieldChange(
        field=field,
        label=label,
        old=old_s,
        new=new_s,
        action=action,
        enabled=enabled and action == ChangeAction.UPDATE,
        locale=locale,
    )


def _loc_changes(
    field: str,
    label: str,
    xml_values: dict[str, str],
    plat_values: dict[str, str],
    locales: list[str],
    *,
    allow_clear: bool,
    enabled: bool,
) -> list[FieldChange]:
    changes: list[FieldChange] = []
    for loc in locales:
        changes.append(
            _change(
                f"{field}.{loc}",
                f"{label} ({loc})",
                plat_values.get(loc, ""),
                xml_values.get(loc, ""),
                allow_clear=allow_clear,
                enabled=enabled,
                locale=loc,
            )
        )
    return changes


def _author_field_changes(
    xml: Article,
    plat: Article,
    locales: list[str],
    *,
    allow_clear: bool,
    enabled: bool,
    default_locale: str = "ru_RU",
) -> tuple[list[FieldChange], list[str]]:
    from ipsas.modules.future_issue_update.author_match import (
        AuthorMatchKind,
        pair_platform_author,
    )
    from ipsas.modules.future_issue_update.author_validation import (
        validate_article_authors,
    )

    changes: list[FieldChange] = []
    warnings: list[str] = []
    # EN→RU fill + обязательные поля / email / ORCID
    statuses, val_warnings = validate_article_authors(
        xml, default_locale=default_locale, fill_ru_from_en=True
    )
    warnings.extend(val_warnings)
    status_by_idx = {s.index: s for s in statuses}

    xml_authors = xml.authors
    # Слоты с authorId — реальные авторы; фамилии из TOC без id не считаем.
    plat_authors = [a for a in plat.authors if a.platform_author_id]
    if not plat_authors and plat.authors:
        warnings.append(
            f"На платформе в TOC указано {len(plat.authors)} авторов, "
            "но authorId не прочитаны — недостающие слоты будут созданы при записи"
        )

    paired = pair_platform_author(xml_authors, plat_authors)
    matched_n = sum(1 for _x, p, k in paired if p is not None and k != AuthorMatchKind.NONE)
    # create только для writable XML-авторов без пары
    create_n = sum(
        1
        for idx, (_x, p, k) in enumerate(paired)
        if (st := status_by_idx.get(idx)) is not None
        and st.writable
        and (p is None or k == AuthorMatchKind.NONE)
    )
    writable_matched_n = sum(
        1
        for idx, (_x, p, k) in enumerate(paired)
        if (st := status_by_idx.get(idx)) is not None
        and st.writable
        and p is not None
        and k != AuthorMatchKind.NONE
    )

    if not plat_authors and any(s.writable for s in statuses):
        warnings.append(
            f"На платформе нет авторов — будут созданы "
            f"{sum(1 for s in statuses if s.writable)} из XML (с валидными полями)"
        )
    elif create_n and writable_matched_n:
        warnings.append(
            f"Частичное совпадение авторов: обновить {writable_matched_n}, создать {create_n}"
        )
    elif create_n and not writable_matched_n and plat_authors:
        warnings.append(
            f"Авторы на платформе ({len(plat_authors)}) не сопоставились с XML — "
            f"будут созданы {create_n} новых (несопоставленные слоты сохраняются "
            f"или удаляются по authors.delete)"
        )
    elif writable_matched_n and writable_matched_n == sum(
        1 for s in statuses if s.writable
    ):
        warnings.append(
            f"Все {writable_matched_n} записываемых авторов XML сопоставлены с платформой"
        )

    if create_n:
        changes.append(
            _change(
                "authors.create",
                "Создать авторов на платформе",
                str(len(plat_authors)),
                str(len(plat_authors) + create_n),
                allow_clear=False,
                enabled=enabled,
            )
        )
    # keep = любой matched XML (в т.ч. non-writable), чтобы не удалить слот
    matched_ids = {
        str(p.platform_author_id)
        for _x, p, k in paired
        if p is not None
        and p.platform_author_id
        and k != AuthorMatchKind.NONE
    }
    if len(plat_authors) > len(matched_ids):
        unmatched_ids = [
            str(a.platform_author_id)
            for a in plat_authors
            if a.platform_author_id and str(a.platform_author_id) not in matched_ids
        ]
        extra_n = len(unmatched_ids)
        warnings.append(
            f"На платформе {extra_n} несопоставленных авторов — будут удалены при записи"
        )
        # new = «целевое число|id:id:…» — writer удаляет по id даже без authors.N.* в плане
        target_n = len(matched_ids) + create_n
        changes.append(
            _change(
                "authors.delete",
                "Удалить несопоставленных авторов на платформе",
                str(len(plat_authors)),
                f"{target_n}|{':'.join(unmatched_ids)}",
                allow_clear=False,
                enabled=enabled,
            )
        )
    for idx, (xml_a, plat_a, kind) in enumerate(paired):
        st = status_by_idx.get(idx)
        slot_enabled = bool(enabled and st and st.writable)
        plat_for_diff = plat_a if plat_a is not None else Author()
        # Служебный bind: всегда enabled для writable — writer пишет по плану,
        # без повторного rematch по subset полей.
        if slot_enabled:
            bind_id = ""
            if (
                plat_a is not None
                and plat_a.platform_author_id
                and kind != AuthorMatchKind.NONE
            ):
                bind_id = str(plat_a.platform_author_id)
            changes.append(
                FieldChange(
                    field=f"authors.{idx}.platformAuthorId",
                    label=f"Автор {idx + 1}, привязка к слоту платформы",
                    old=bind_id,
                    new=bind_id,
                    action=ChangeAction.UPDATE,
                    enabled=True,
                )
            )
        slot_changes = _author_slot_changes(
            idx,
            xml_a,
            plat_for_diff,
            locales,
            allow_clear=allow_clear,
            enabled=slot_enabled,
        )
        if st and st.writable and not st.orcid_ok:
            for ch in slot_changes:
                if ch.field.endswith(".orcid"):
                    ch.enabled = False
        changes.extend(slot_changes)
        if plat_a is not None and slot_enabled:
            for loc in locales:
                plat_given = plat_a.given.get(loc, "")
                xml_given = xml_a.given.get(loc, "")
                if (
                    plat_given
                    and xml_given
                    and len(plat_given.rstrip(".")) > 1
                    and xml_given.endswith(".")
                ):
                    warnings.append(
                        f"Автор {idx + 1}: на платформе полное имя «{plat_given}», "
                        f"в XML инициалы «{xml_given}»"
                    )
            if kind == AuthorMatchKind.INDEX:
                warnings.append(
                    f"Автор {idx + 1}: сопоставлен по порядковому номеру — проверьте вручную"
                )
            elif kind == AuthorMatchKind.SURNAME:
                warnings.append(
                    f"Автор {idx + 1}: сопоставлен только по фамилии"
                )
    return changes, warnings


def _author_slot_changes(
    idx: int,
    xml_a: Author,
    plat_a: Author,
    locales: list[str],
    *,
    allow_clear: bool,
    enabled: bool,
) -> list[FieldChange]:
    n = idx + 1
    changes: list[FieldChange] = []
    changes.extend(
        _loc_changes(
            f"authors.{idx}.lastName",
            f"Автор {n}, фамилия",
            xml_a.surnames,
            plat_a.surnames,
            locales,
            allow_clear=allow_clear,
            enabled=enabled,
        )
    )
    changes.extend(
        _loc_changes(
            f"authors.{idx}.firstName",
            f"Автор {n}, имя (из инициалов XML)",
            xml_a.given,
            plat_a.given,
            locales,
            allow_clear=allow_clear,
            enabled=enabled,
        )
    )
    changes.extend(
        _loc_changes(
            f"authors.{idx}.middleName",
            f"Автор {n}, отчество (из инициалов XML)",
            xml_a.middle,
            plat_a.middle,
            locales,
            allow_clear=allow_clear,
            enabled=enabled,
        )
    )
    changes.extend(
        _loc_changes(
            f"authors.{idx}.affiliation",
            f"Автор {n}, организация",
            xml_a.affiliation,
            plat_a.affiliation,
            locales,
            allow_clear=allow_clear,
            enabled=enabled,
        )
    )
    changes.extend(
        _loc_changes(
            f"authors.{idx}.address",
            f"Автор {n}, адрес организации",
            xml_a.address,
            plat_a.address,
            locales,
            allow_clear=allow_clear,
            enabled=enabled,
        )
    )
    changes.extend(
        _loc_changes(
            f"authors.{idx}.biography",
            f"Автор {n}, звание / должность (otherInfo)",
            xml_a.other_info,
            plat_a.other_info,
            locales,
            allow_clear=allow_clear,
            enabled=enabled,
        )
    )
    changes.append(
        _change(
            f"authors.{idx}.email",
            f"Автор {n}, email",
            plat_a.email,
            xml_a.email,
            allow_clear=allow_clear,
            enabled=enabled,
        )
    )
    changes.append(
        _change(
            f"authors.{idx}.orcid",
            f"Автор {n}, ORCID",
            plat_a.orcid,
            xml_a.orcid,
            allow_clear=allow_clear,
            enabled=enabled,
        )
    )
    return changes


def article_field_changes(
    xml: Article,
    plat: Article,
    config: AppConfig,
) -> tuple[list[FieldChange], list[str]]:
    allow_clear = config.safety.allow_clear_empty
    enabled_fields = set(config.fields.default_enabled)
    locales = [config.platform.default_locale, config.platform.secondary_locale]
    changes: list[FieldChange] = []

    changes.extend(
        _loc_changes(
            "title",
            "Название",
            xml.titles.values,
            plat.titles.values,
            locales,
            allow_clear=allow_clear,
            enabled="title" in enabled_fields,
        )
    )
    changes.extend(
        _loc_changes(
            "abstract",
            "Аннотация",
            xml.abstracts.values,
            plat.abstracts.values,
            locales,
            allow_clear=allow_clear,
            enabled="abstract" in enabled_fields,
        )
    )
    xml_kw = {loc: join_keywords(xml.keywords.get(loc, [])) for loc in locales}
    plat_kw = {loc: _platform_keyword_text(plat.keywords.get(loc, [])) for loc in locales}
    changes.extend(
        _loc_changes(
            "keywords",
            "Ключевые слова",
            xml_kw,
            plat_kw,
            locales,
            allow_clear=allow_clear,
            enabled="keywords" in enabled_fields,
        )
    )

    _, _, xml_pages = parse_pages(xml.pages)
    _, _, plat_pages = parse_pages(plat.pages)
    changes.append(
        _change(
            "pages",
            "Страницы",
            plat_pages or plat.pages,
            xml_pages or xml.pages,
            allow_clear=allow_clear,
            enabled="pages" in enabled_fields,
        )
    )

    changes.append(
        _change(
            "doi",
            "DOI",
            plat.doi,
            xml.doi,
            allow_clear=allow_clear,
            enabled="doi" in enabled_fields,
        )
    )
    changes.append(
        _change(
            "udk",
            "УДК",
            plat.udk,
            xml.udk,
            allow_clear=allow_clear,
            enabled="udk" in enabled_fields,
        )
    )
    changes.append(
        _change(
            "art_type",
            "Тип публикации",
            plat.art_type,
            xml.art_type,
            allow_clear=allow_clear,
            enabled="art_type" in enabled_fields,
        )
    )
    changes.append(
        _change(
            "date_received",
            "Дата поступления",
            iso_date(plat.date_received),
            iso_date(xml.date_received),
            allow_clear=allow_clear,
            enabled="date_received" in enabled_fields,
        )
    )
    changes.append(
        _change(
            "date_accepted",
            "Дата принятия",
            iso_date(plat.date_accepted),
            iso_date(xml.date_accepted),
            allow_clear=allow_clear,
            enabled="date_accepted" in enabled_fields,
        )
    )
    citations_enabled = "citations" in enabled_fields
    changes.append(
        _change(
            "citations",
            "Список литературы (англ.)",
            plat.citations,
            xml.citations,
            allow_clear=allow_clear,
            enabled=citations_enabled,
        )
    )
    changes.append(
        _change(
            "citations.ru_RU",
            "Список литературы (рус.)",
            plat.citations_ru,
            xml.citations_ru,
            allow_clear=allow_clear,
            enabled=citations_enabled,
        )
    )
    changes.extend(
        _loc_changes(
            "funding",
            "Финансирование",
            xml.funding.values,
            plat.funding.values,
            locales,
            allow_clear=allow_clear,
            enabled="funding" in enabled_fields,
        )
    )
    authors_enabled = "authors" in enabled_fields and config.safety.apply_authors
    author_changes, author_warnings = _author_field_changes(
        xml,
        plat,
        locales,
        allow_clear=allow_clear,
        enabled=authors_enabled,
        default_locale=config.platform.default_locale,
    )
    changes.extend(author_changes)
    # PDF is opt-in via per-article checkbox; never auto-enabled from defaults.
    changes.append(_pdf_field_change(xml, plat))
    return changes, author_warnings


def _pdf_field_change(xml: Article, plat: Article) -> FieldChange:
    """Offer attaching the local XML PDF as a galley (enabled only by user checkbox)."""
    filename = (xml.pdf_filename or "").strip()
    old = "; ".join(plat.galley_filenames) if plat.galley_filenames else ""
    exists = bool(xml.pdf_check and xml.pdf_check.exists)
    if not filename:
        return FieldChange(
            field="pdf",
            label="PDF-гранка",
            old=old,
            new="",
            action=ChangeAction.SKIP_MISSING_IN_XML,
            enabled=False,
        )
    if not exists:
        return FieldChange(
            field="pdf",
            label="PDF-гранка",
            old=old,
            new=filename,
            action=ChangeAction.SKIP_MISSING_IN_XML,
            enabled=False,
        )
    return FieldChange(
        field="pdf",
        label="PDF-гранка",
        old=old,
        new=filename,
        action=ChangeAction.UPDATE,
        enabled=False,
    )


def issue_field_changes(_xml: Issue, _plat: Issue, _config: AppConfig) -> list[FieldChange]:
    """Issue metadata is never written; only confirmed article fields are updated."""
    return []


def build_plan(
    xml_issue: Issue,
    platform_issue: Issue,
    matches: list[MatchCandidate],
    config: AppConfig | None = None,
    field_overrides: dict[tuple[int, str], bool] | None = None,
) -> ChangePlan:
    cfg = config or load_config()
    overrides = field_overrides or {}
    xml_by_index = {a.xml_index: a for a in xml_issue.articles if a.xml_index is not None}
    plat_by_id = {
        str(a.platform_article_id): a
        for a in platform_issue.articles
        if a.platform_article_id
    }

    plan = ChangePlan(issue_changes=issue_field_changes(xml_issue, platform_issue, cfg))
    used: set[str] = set()

    for match in matches:
        xml_art = xml_by_index.get(match.xml_index)
        if xml_art is None:
            continue
        plat_id = match.linked_platform_id
        if plat_id is None:
            plan.unmatched_xml.append(match.xml_index)
            plan.article_plans.append(
                ArticlePlan(
                    xml_index=match.xml_index,
                    platform_article_id=None,
                    status=match.status,
                    decision=match.decision,
                    warnings=["Соответствие на платформе не найдено"],
                )
            )
            continue
        if match.decision == Decision.EXCLUDE:
            used.add(plat_id)
            plan.article_plans.append(
                ArticlePlan(
                    xml_index=match.xml_index,
                    platform_article_id=plat_id,
                    status=match.status,
                    decision=match.decision,
                    warnings=["Статья исключена из обновления"],
                )
            )
            continue
        if plat_id in used:
            plan.warnings.append(
                f"Платформенная статья {plat_id} назначена дважды — вторая связь пропущена"
            )
            plan.unmatched_xml.append(match.xml_index)
            continue
        used.add(plat_id)
        plat_art = plat_by_id.get(plat_id) or plat_by_id.get(str(plat_id))
        if plat_art is None:
            plan.unmatched_xml.append(match.xml_index)
            continue

        will_update = match.will_update
        changes, author_warnings = article_field_changes(xml_art, plat_art, cfg)
        for ch in changes:
            key = (match.xml_index, ch.field)
            if not will_update:
                if ch.action == ChangeAction.UPDATE:
                    ch.enabled = False
                continue
            if key in overrides:
                ch.enabled = bool(overrides[key]) and ch.action == ChangeAction.UPDATE
        warnings: list[str] = list(author_warnings)
        if xml_art.pdf_check and xml_art.pdf_check.warning:
            warnings.append(xml_art.pdf_check.warning)
        if xml_art.pdf_filename and not (xml_art.pdf_check and xml_art.pdf_check.exists):
            warnings.append("PDF статьи отсутствует или не проверен — гранка не загружается")
        plan.article_plans.append(
            ArticlePlan(
                xml_index=match.xml_index,
                platform_article_id=plat_id,
                status=match.status,
                decision=match.decision,
                changes=changes,
                warnings=warnings,
            )
        )
        if will_update:
            _add_requests(plan, cfg, platform_issue, plat_id, changes)

    for plat in platform_issue.articles:
        plat_key = str(plat.platform_article_id) if plat.platform_article_id else ""
        if plat_key and plat_key not in used:
            plan.unmatched_platform.append(plat_key)

    if any(ch.action == ChangeAction.UPDATE and ch.enabled for ch in plan.issue_changes):
        journal = platform_issue.journal_path or xml_issue.journal_path
        issue_id = platform_issue.platform_issue_id or ""
        plan.planned_requests.insert(
            0,
            PlannedRequest(
                method="POST",
                url_template=cfg.format_url(
                    cfg.platform.urls.edit_issue,
                    journal=journal,
                    issue_id=issue_id,
                ),
                object_id=issue_id,
                fields=[c.field for c in plan.issue_changes if c.enabled],
                purpose="Обновить поля выпуска (editIssue)",
            ),
        )
    return plan


def _will_update(match: MatchCandidate) -> bool:
    return match.will_update


def _add_requests(
    plan: ChangePlan,
    cfg: AppConfig,
    platform_issue: Issue,
    article_id: str,
    changes: list[FieldChange],
) -> None:
    journal = platform_issue.journal_path
    enabled = [c for c in changes if c.enabled and c.action == ChangeAction.UPDATE]
    if not enabled:
        return
    meta_fields = [
        c.field
        for c in enabled
        if c.field.split(".")[0]
        in {"title", "abstract", "keywords", "doi", "udk", "art_type", "citations", "funding"}
        or c.field in {"authors.create", "authors.delete"}
    ]
    if meta_fields:
        plan.planned_requests.append(
            PlannedRequest(
                method="POST",
                url_template=cfg.format_url(
                    cfg.platform.urls.save_metadata, journal=journal
                ),
                object_id=article_id,
                fields=meta_fields,
                purpose="Сохранить метаданные статьи (saveMetadata)",
            )
        )
    author_fields = [
        c.field
        for c in enabled
        if c.field.startswith("authors.")
        and c.field not in {"authors.create", "authors.delete"}
    ]
    if author_fields:
        plan.planned_requests.append(
            PlannedRequest(
                method="POST",
                url_template=cfg.format_url(
                    cfg.platform.urls.edit_metadata_save, journal=journal
                ),
                object_id=article_id,
                fields=author_fields,
                purpose="Сохранить авторов (editMetadataSave, модалка)",
            )
        )
    if any(c.field == "pages" for c in enabled):
        plan.planned_requests.append(
            PlannedRequest(
                method="POST",
                url_template=cfg.format_url(
                    cfg.platform.urls.update_issue_toc,
                    journal=journal,
                    issue_id=platform_issue.platform_issue_id or "",
                ),
                object_id=article_id,
                fields=["pages"],
                purpose="Обновить страницы в содержании (updateIssueToc, без remove[])",
            )
        )
    date_fields = [c.field for c in enabled if c.field in {"date_received", "date_accepted"}]
    if date_fields:
        plan.planned_requests.append(
            PlannedRequest(
                method="POST",
                url_template=cfg.format_url(
                    cfg.platform.urls.update_scheduling,
                    journal=journal,
                    article_id=article_id,
                ),
                object_id=article_id,
                fields=date_fields,
                purpose="Обновить даты (updateScheduling, issueId не меняется)",
            )
        )
    if any(c.field == "pdf" for c in enabled):
        plan.planned_requests.append(
            PlannedRequest(
                method="POST",
                url_template=cfg.format_url(
                    cfg.platform.urls.upload_layout_file, journal=journal
                ),
                object_id=article_id,
                fields=["pdf"],
                purpose="Прикрепить PDF и сделать видимым (uploadLayoutFile + invisibleGalley)",
            )
        )
