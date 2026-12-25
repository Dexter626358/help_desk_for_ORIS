# Обновление будущего выпуска из XML/ZIP

| | |
|---|---|
| Web | `/services/future-issue-update` |
| Сценарий | `ipsas/services/future_issue_update.py` |
| Домен | `ipsas/modules/future_issue_update/` |
| Спека | `specs/005-future-issue-update/` |
| Тесты | `tests/test_future_issue_update.py` |

Сервис сопоставляет статьи ZIP редакции (journal XML + PDF) с будущим выпуском на
платформе или в песочнице, даёт визуально подтвердить пары и обновляет метаданные
подтверждённых статей. PDF-гранки уходят только при отдельной галочке.

## Вход

1. Ссылка на выпуск: `…/editor/issueToc/<id>` (или `issueData`).
2. ZIP: один (или несколько) `.xml` журнала и `.pdf` статей.

Перед запуском заполните **номера страниц** статей в TOC выпуска на платформе —
в UI плагина страницы не вводятся; они участвуют в сопоставлении.

## Поток

1. Разбор ZIP (`zip_safe`) и чтение выпуска (TOC + метаданные статей).
2. Автосопоставление (DOI, страницы, название, авторы…).
3. Ревью: название, **полный** список авторов, страницы, аннотация (раскрывается).
4. «Статья соответствует», rematch, опционально «Прикрепить PDF» (AJAX, без перезагрузки).
5. Предпросмотр плана изменений.
6. Фоновая запись с прогресс-баром (N / M статей) при `PLATFORM_APPLY_ENABLED=1`.

## Auth

Хост URL определяет окружение:

- `journals.rcsi.science` → платформа (`PLATFORM_*`)
- `f23g45…` / `SANDBOX_BASE_URL` → песочница (`SANDBOX_GATE_*`, `SANDBOX_OJS_*`)

Хост должен быть в `ISSUE_FETCH_ALLOWED_HOSTS`.

## Какие поля обновляются из XML

Для подтверждённой статьи (локали RU/EN, где есть):

| Из XML | На платформе |
|--------|--------------|
| Название | `title[loc]` |
| Аннотация | `abstract[loc]` |
| Ключевые слова | `subject[loc]` |
| Страницы | `pages[articleId]` в TOC |
| DOI | `doiSuffix` |
| УДК | `UDKCode` |
| Тип статьи | `artType` |
| Даты поступления / принятия | `dateSubmitted` / `dateAccepted` |
| Литература EN / RU | `citations` / `localeCitations[ru_RU]` |
| Финансирование | `sponsor[loc]` |
| Авторы: ФИО, orgName, **address**, email, ORCID, otherInfo | формы автора |

Не обновляются по умолчанию: раздел, дата публикации, язык, поля самого выпуска
(том/номер/год). Пустые значения из XML платформу не затирают. Статьи не создаются
и не удаляются.

PDF → `uploadLayoutFile` + показ гранки, только если стоит галочка на карточке.

Чтобы снять с будущего выпуска **все** статьи (архив без письма, без фильтра
отправителя), используйте отдельный сервис
[`/services/archive-issue`](archive_issue.md).

## Структура кода

```
ipsas/modules/future_issue_update/
  archive.py / session.py / progress.py   # ZIP, сессия на диске, прогресс apply
  xml_parser.py / matching.py / planner.py / present.py
  pipeline.py / service.py
  platform/reader.py / platform/writer.py
ipsas/services/future_issue_update.py     # auth sandbox|platform
ipsas/web/future_issue_update.py          # blueprint
```
