# Структура проекта IPSAS

**IPSAS** (Internal Publishing Support System; репозиторий исторически `Help_desk_for_ORIS`) — Flask-приложение без БД и авторизации: веб-инструменты для XML журналов, списков литературы, метаданных выпусков и связанных задач публикации.

| Роль | Точка входа |
|------|-------------|
| Локальный запуск | `run.py` → `create_app()` |
| Production (Gunicorn) | `wsgi:app` / `ipsas.web.wsgi:app` |
| Production (Docker Compose) | `docker compose up -d --build` → Nginx → Gunicorn в контейнере |
| CLI-отчёт journal XML | `python -m ipsas.cli report input.xml` |
| CLI JATS → Метафора | `python -m ipsas.cli validate article.xml\|issue.zip` (`--json`) |
| Конфиг пакета | `pyproject.toml` (+ тонкий `setup.py`) |

---

## Слои

```
HTTP (ipsas/web)
  → сценарии (ipsas/services)
  → домен (ipsas/modules/…)
  → общие (ipsas/common)
  → фоновые задачи (ipsas/jobs)
```

Старые пути (`journal_xml_analyzer`, `journal_xml_report/`, `reference_*`, `validator`, `issue_metadata_parser`, `web/issue_metadata_tasks`, …) — **compatibility shim**.

---

## Дерево каталогов

```
Help_desk_for_ORIS/
├── run.py / wsgi.py
├── report_generator.py         # CLI-обёртка → journal_xml
├── pyproject.toml / setup.py / requirements.txt / requirements-dev.txt
├── runtime.txt / Procfile / railway.json
├── Dockerfile                  # production-образ: Python 3.11, uid 10001
├── docker-compose.yml          # основной запуск: nginx → 127.0.0.1:8000
├── .gitlab-ci.yml              # CI только на тесты (деплоя нет)
├── .gitattributes              # LF для *.sh и *.yml
├── deploy/                     # развёртывание и эксплуатация
│   ├── SERVER_DEPLOY.md        # пошаговая инструкция для сервера
│   ├── nginx.example.conf      # reverse proxy (+ примеры TLS / Basic Auth)
│   ├── ipsas.env.production.example  # шаблон .env для production
│   ├── ipsas.service.example   # unit-файл systemd (альтернатива compose)
│   ├── smoke-test.sh / .ps1    # проверки живого инстанса, включая /services/archive-issue
│   └── IPSAS_VERSION           # версия, проставленная в образ
├── .specify/                   # Spec Kit: конституция, скрипты, шаблоны
├── .opencode/commands/         # команды /speckit.*
├── specs/                      # спецификации: specs/NNN-<slug>/{spec,plan,tasks}.md
├── PASSPORT.md                 # технический паспорт экземпляра: стек, инфраструктура,
│                               #   эксплуатация, диагностика отказа
├── README.md / QUICKSTART.md / DEPLOYMENT.md / RAILWAY_DEPLOY.md / STRUCTURE.md
├── schemas/                    # XSD (journal3.xsd)
├── ipsas/
│   ├── cli.py
│   ├── common/                 # validation, ssrf, zip_safe, xml_secure,
│   │                           # models (Finding), rate_limit, exceptions
│   ├── config/settings.py      # env, SECRET_KEY, лимиты, TTL, PLATFORM_*, SANDBOX_*
│   ├── jobs/issue_metadata.py  # файловое хранилище task JSON
│   ├── services/               # сценарии UI
│   ├── modules/                # доменная логика (+ shim’ы)
│   ├── utils/                  # logger, temp_files, download_names, …
│   └── web/                    # Flask: app, blueprints, templates, static
├── setup_sandbox_journal.py    # CLI базовой настройки журнала в песочнице
├── upload_issue_images.py      # CLI: рисунки выпуска → доп. файлы
├── archive_issue.py            # CLI: архивация всех статей будущего выпуска
├── tests/
└── temp/ / logs/ / data/       # runtime; в compose — именованные тома
```
---

## `ipsas/common/`

| Модуль | Назначение |
|--------|------------|
| `validation.py` | Файл / URL / email (не XSD, не JATS) |
| `ssrf.py` | Защита исходящих URL (`ISSUE_FETCH_ALLOWED_HOSTS`) |
| `zip_safe.py` | Безопасная распаковка ZIP |
| `xml_secure.py` | Безопасный lxml XMLParser |
| `models.py` | `Severity`, `Finding` |
| `rate_limit.py` | Concurrent + rate для POST `/services/*` |
| `exceptions.py` | `IpsasError` и наследники |

Shim: `ipsas.modules.validator` → `common.validation`.

---

## Домен: `ipsas/modules/`

### Journal XML — `parse → validate → analyze → render`

```
journal_xml/
├── models.py / parser.py / validators.py / text_utils.py
├── analyzer.py
├── editorial_letter.py   # письмо для редакции (.txt) после валидатора XML
└── report/renderer.py + standalone.py   # CSS из static/theme.css+app.css
```

API: `ipsas.modules.journal_xml`.  
Shim’ы: `journal_xml_analyzer.py`, `journal_xml_report/`, `xml_report_generator.py`.

### Библиография — `bibliography/`

`processor` / `cleaner` / `formatter`. Shim’ы: `reference_*.py`.

### PDF — `pdf_matching/`

`matcher`, `models`, `zip_names`, `service`. Shim: `pdf_matcher.py`.

### Аудит выпуска — `issue_metadata/`

```
orchestrator.py     # IssueMetadataParser
jats.py / merge.py / lang.py
parsers.py / validators.py / rules.py / models.py
findings.py         # warning_dict, мост к Finding
editorial_letter.py # текст письма для редакции (.txt)
report_summary.py / http_client.py
```

Shim: `issue_metadata_parser.py`.

### Сайт журнала — `journal_site/`

Проверка экспорта OJS `.data` по чек-листу настройки (уровень БАЗА).  
Документация: `docs_urls.py` → коллекция [modulbaza](https://docs.rcsi.science/s/modulbaza).

Ключевые модули: `data_check.py`, `default_setup_checklist.py`, `checklist_messages.py`,
`docs_urls.py`, `fix_guides.py` / `form_guides.py`, `editorial_letter.py`,
`criteria.py` / `evaluate.py` (режим публичного сайта, если используется).

В UI подробного отчёта показываются только незакрытые пункты (статус ≠ «выполнено»).

### ENG-метаданные — `eng_metadata/`

Разбор ZIP (JSON + PDF), сессия правки, подготовка payload, опциональная запись в OJS
(`platform_auth`, `platform_client`, `platform_update`). Флаг `PLATFORM_APPLY_ENABLED`.

### Архивация «Новые» — `archive_by_sender/`

Логика как у корневого `archive_submissions_by_sender.py`: очередь Unassigned →
проверка поля «Отправитель» → `unsuitableSubmission` с кнопкой «Пропустить».

`constants.py` (список ФИО по умолчанию), `parser.py`, `service.py`, `models.py`.

### Архивация будущего выпуска — `archive_issue/`

Ссылка `editor/issueToc` → все статьи содержания → `unsuitableSubmission` с кнопкой
«Пропустить», без фильтра отправителя. Web: `/services/archive-issue`.
CLI: `archive_issue.py`. Docs: `docs/archive_issue.md`.

### Рисунки выпуска — `issue_supp_images/`

Сопоставление папок `{start}-{end}_images` из ZIP с интервалами страниц в issueToc,
загрузка в доп. файлы статей. CLI: `upload_issue_images.py`.
Подписи: `figure_captions.json` — `{"Fig. 1": {"ru": "…", "en": "…"}}`
(ключи опциональны; legacy-строка → RU).

### Будущий выпуск из XML — `future_issue_update/`

ZIP редакции (XML + PDF) + URL будущего выпуска → сопоставление статей,
ревью (название/авторы/страницы/аннотация), подтверждение, dry-run, запись
метаданных (и PDF по галочке) на платформу или в песочницу.
Web: `/services/future-issue-update`. Docs: `docs/future_issue_update.md`.

### JATS для Метафоры — `metafora_jats/`

Проверка обязательных данных статьи перед загрузкой в ИС «Метафора»
(без XSD, без сети). Вход: один JATS XML или ZIP выпуска (безопасно через `zip_safe`).

```
metafora_jats/
├── models.py / parser.py / validator.py / article_types.py
└── rules/          # M001–M010 (тип, название, дата, страницы, DOI, EDN,
                    # авторы, литература, аффилиации-info)
```

Сервис: `ipsas/services/validate_metafora_jats.py` → `MetaforaJatsResult`.  
Web: `/services/metafora-jats` (`ipsas/web/metafora_jats.py`).  
CLI: `python -m ipsas.cli validate`.  
Фикстура: `tests/fixtures/metafora_jats/valid_research_371947.xml`.

### Песочница — `sandbox_journal_setup/`

Базовая настройка ветки журнала на f23g45: GATE (Basic Auth) + OJS login,
языки RU/EN, раздел «Статьи», RT, DOI/EDN, метрики, generic whitelist,
browse (по разделам), setup 3–5 (в т.ч. шаблон содержания главной).

CLI: `setup_sandbox_journal.py "https://f23g45.rcsi.science/257/index"` (`--apply` для записи).
Web: `/services/sandbox-journal-setup`. Env: `SANDBOX_GATE_*` / `SANDBOX_OJS_*` (alias `USER1`/`USER2`).

### Разделы из CSV — `journal_sections/`

Сверка `manager/sections` с CSV (`number;title_ru;short_title_ru;title_en;short_title_en`)
и создание отсутствующих через `createSection` (матч по русскому названию).
Опция `--sort-alpha` / checkbox: выстроить разделы A→Я по RU через `moveSection`
(можно **без CSV**, только URL журнала / `…/manager/sections`;
раздел «Статьи» не перемещается).

Работает с песочницей (`f23g45`) и платформой (`journals.rcsi.science`);
auth выбирается по хосту URL. Локальный `journal_sections.csv` в корне — в `.gitignore`;
пример формата: `tests/fixtures/journal_sections.csv`.

CLI: `sync_journal_sections.py --journal-url … [--csv …] [--sort-alpha]` (`--apply`).
Web: `/services/journal-sections`.  
Документация: [`docs/journal_sections.md`](docs/journal_sections.md).

### Поиск дублей — `article_duplicates/`

Эталон — journal XML или опубликованный выпуск (HTML статей). Сравнение
с рукописями **активных** очередей редактора (Новые / На рецензии / В редакции;
Архив не берём). Локальный ranking: RapidFuzz WRatio по названию + Jaccard по
авторам; до 5 кандидатов на статью. Полное совпадение авторов проходит даже при
низком title score. Архивация без письма (как `archive_by_sender`) — только после
подтверждения сотрудника и только для неопубликованных.

CLI: `find_article_duplicates.py --journal-url … --xml …` или `--issue-url …`
(`--archive-ids`, `--apply-archive`).
Web: `/services/article-duplicates`.
Документация: [`docs/article_duplicates.md`](docs/article_duplicates.md).

### Прочее

| Модуль | Назначение |
|--------|------------|
| `xml_validator.py` / `xsd_validator.py` | XSD / синтаксис |
| `issue_pdf_csv_builder.py` | CSV для загрузки PDF |
| `xml_editor/` | Встроенный редактор journal XML |

---

## `ipsas/services/`

| Файл | Сценарий |
|------|----------|
| `validate_xml.py` | XSD + метаданные journal |
| `build_journal_report.py` | HTML-отчёт |
| `process_references.py` | Нумерация / clean / format |
| `match_issue_pdfs.py` | ZIP → PDF в XML |
| `audit_published_issue.py` | Парсинг выпуска + worker |
| `build_issue_pdf_csv.py` | CSV к выпуску |
| `check_journal_site.py` | Проверка `.data` / сайта журнала |
| `eng_metadata_review.py` | Сессия ENG-метаданных |
| `future_issue_update.py` | Будущий выпуск: ZIP ↔ issueToc, apply |
| `archive_by_sender.py` | Архивация «Новые» по отправителю |
| `archive_issue.py` | Архивация всех статей будущего выпуска |
| `journal_sections.py` | Разделы журнала из CSV |
| `article_duplicates.py` | Поиск дублей XML ↔ очереди редактора |
| `validate_metafora_jats.py` | JATS XML / ZIP выпуска для Метафоры |

---

## Web (`ipsas/web/`)

- `app.py` — фабрика, health `/health/live` `/health/ready`, rate guard, CSRF, error handlers  
  (тихие 404 для `/favicon.ico` и служебных путей без flash «Страница не найдена»)
- `file_ops.py` — upload/temp/download XML  
- `routes.py` — dashboard + заглушки «В разработке»  
- Blueprints: `xml_validation`, `metafora_jats`, `xml_report`, `reference_*`, `pdf_matching`,
  `issue_pdf_csv`, `issue_metadata`, `journal_site_check`, `eng_metadata`, `archive_by_sender`,
  `issue_supp_images`, `future_issue_update`, `archive_issue`, `journal_sections`, `article_duplicates`,
  `sandbox_journal_setup`, `xml_editor`
- Пакет `issue_metadata/` — `routes.py` + `inflight.py`  
- Shim: `issue_metadata_tasks.py` → `ipsas.jobs.issue_metadata`  
- `templates/` + `static/css/{theme,app}.css`

Префикс маршрутов сервисов: `/services` (кроме `main`).

---

## Сервисы UI ↔ код

| Сервис (UI) | Service | Домен |
|-------------|---------|--------|
| Валидатор XML | `validate_xml` | `journal_xml` + `xml_validator` |
| HTML-отчёт XML | `build_journal_report` | `journal_xml.report` |
| Список литературы | `process_references` | `bibliography` |
| Добавить PDF в XML | `match_issue_pdfs` | `pdf_matching` |
| Проверить выпуск | `audit_published_issue` | `issue_metadata` + `web/issue_metadata` |
| CSV для PDF | `build_issue_pdf_csv` | `issue_pdf_csv_builder` |
| Проверить сайт журнала | `check_journal_site` | `journal_site` |
| ENG-метаданные | `eng_metadata_review` | `eng_metadata` |
| Архивация по отправителю | `archive_by_sender` | `archive_by_sender` |
| Рисунки → доп. файлы | (web `issue_supp_images`) | `issue_supp_images` |
| Будущий выпуск из XML | `future_issue_update` | `future_issue_update` |
| Архивация будущего выпуска | `archive_issue` | `archive_issue` |
| JATS для Метафоры | (web `metafora_jats`) / `ipsas.cli validate` (XML или ZIP) | `metafora_jats` |
| Настройка в песочнице | (web `sandbox_journal_setup`) | `sandbox_journal_setup` |
| Разделы из CSV | `journal_sections` | `journal_sections` |
| Поиск дублей статей | `article_duplicates` | `article_duplicates` |
| Редактор XML | (web `xml_editor`) | `xml_editor` |

---

## Тесты (`tests/`)

| Группа | Файлы |
|--------|--------|
| Journal XML | `test_xml_report_generator.py` |
| Аудит выпуска | `test_issue_metadata_*.py`, `test_issue_metadata_web_refactor.py` |
| PDF / литература | `test_pdf_matching.py`, `test_reference_processor.py` |
| Сайт журнала | `test_journal_site_*.py` |
| ENG-метаданные | `test_eng_metadata.py` |
| Архивация «Новые» | `test_archive_by_sender.py` |
| Архивация будущего выпуска | `test_archive_issue.py` |
| Рисунки выпуска | `test_issue_supp_images.py` |
| Будущий выпуск из XML | `test_future_issue_update.py` |
| JATS Метафора | `test_metafora_jats.py`, `test_metafora_jats_ui.py` |
| Песочница | `test_sandbox_journal_setup.py` |
| Разделы из CSV | `test_journal_sections.py` |
| Поиск дублей | `test_article_duplicates.py` |
| Безопасность / prod | `test_security.py`, `test_production_hardening.py` |
| Общее | `test_validator.py`, `test_maintainability.py`, `test_download_names.py`, `test_operation_history_and_cleaner.py` |

```bash
pytest
```

---

## Runtime и production

| Каталог / тема | Замечание |
|----------------|-----------|
| `temp/` | Загрузки, отчёты, tasks; TTL; lock’и активных jobs не чистятся |
| `logs/` | Локально файл; в production — stdout (`LOG_TO_FILE=0`) |
| `data/` | Зарезервировано; в compose — именованный том `ipsas-data` |
| `SECRET_KEY` | Обязателен при `IPSAS_ENV=production` |
| Лимиты | `MAX_CONTENT_LENGTH`, `MAX_CONCURRENT_JOBS`, `RATE_LIMIT_PER_MINUTE` |
| SSRF | `ISSUE_FETCH_ALLOWED_HOSTS` (**обязателен** в production) |
| Платформа | `PLATFORM_*` / `RCSI_*`, `PLATFORM_APPLY_ENABLED` |
| Песочница | `SANDBOX_GATE_*` / `SANDBOX_OJS_*` (alias `USER1`/`USER2`), `SANDBOX_BASE_URL` |
| Proxy | `TRUST_PROXY_HEADERS=true` за Nginx, иначе все запросы попадают в общий rate limit |
| Cookie | `SESSION_COOKIE_SECURE=false`, пока сервис на HTTP |

---

## Развёртывание (`deploy/`)

Документы и шаблоны отделены от кода приложения. Ни один файл в `deploy/` не импортируется
модулями `ipsas/`.

| Файл | Роль |
|------|------|
| `SERVER_DEPLOY.md` | Пошаговая инструкция: подготовка хоста, `.env`, compose, Nginx, диагностика |
| `nginx.example.conf` | Reverse proxy; в комментариях — варианты с TLS и Basic Auth |
| `ipsas.env.production.example` | Шаблон `.env`; содержит только фиктивные значения |
| `ipsas.service.example` | Unit-файл systemd для запуска без Docker |
| `smoke-test.sh` / `smoke-test.ps1` | 18 проверок живого инстанса (health + маршруты `/services/*`) |
| `IPSAS_VERSION` | Версия, которую сборка образа проставляет в `/app/IPSAS_VERSION` |

Топология: Nginx слушает `:80` и проксирует на `127.0.0.1:8000`, контейнер публикует порт
только на loopback. Поэтому снаружи доступен лишь порт 80, а проверять бэкенд удобно
локально через `curl http://127.0.0.1:8000/health`.

Пути к данным (`TEMP_DIR`, `DATA_DIR`) монтируются именованными томами `ipsas-temp` и
`ipsas-data`: контейнер работает от непривилегированного пользователя, и bind mount каталога
хоста приводит к неверным правам.

---

## Spec Kit (`.specify/`, `.opencode/`, `specs/`)

Инфраструктура Spec-Driven Development, развёрнута в корне репозитория.

| Каталог | Содержимое |
|---------|------------|
| `.specify/memory/constitution.md` | Конституция проекта: принципы, ограничения, Governance |
| `.specify/scripts/powershell/` | `create-new-feature.ps1`, `setup-plan.ps1`, `setup-tasks.ps1`, `check-prerequisites.ps1` |
| `.specify/templates/` | Шаблоны `spec`, `plan`, `tasks`, `checklist`, `constitution` |
| `.opencode/commands/` | Слэш-команды `/speckit.specify`, `.clarify`, `.plan`, `.checklist`, `.tasks`, `.analyze`, `.implement` и др. |
| `specs/NNN-<slug>/` | Спецификация конкретной фичи: `spec.md`, `plan.md`, `tasks.md` |

Рабочий цикл: `/speckit.specify` → `/speckit.clarify` → `/speckit.plan` → `/speckit.checklist`
→ `/speckit.tasks` → `/speckit.analyze` → `/speckit.implement`.

Инструкция по установке и использованию — в [README.md](README.md#работа-по-spec-kit).
Текущие спецификации: [`specs/001-speckit-baseline/`](specs/001-speckit-baseline/spec.md),
[`specs/002-server-deployment/`](specs/002-server-deployment/spec.md),
[`specs/003-technical-passport/`](specs/003-technical-passport/spec.md).

Машинное состояние (`.specify/feature.json`, `.specify/integration.json`) исключено
`.specify/.gitignore` и в репозиторий не попадает.
