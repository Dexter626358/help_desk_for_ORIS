# Plan: 005-future-issue-update

## Approach

Портировать логику из `Update future issue` в пакет `ipsas.modules.future_issue_update`
и обернуть в Flask-плагин IPSAS (сессии на диске, auth платформа/песочница, UI ревью).

## Layers

- `modules/future_issue_update/` — XML, matching, planner, present, reader/writer, session
- `services/future_issue_update.py` — выбор auth
- `web/future_issue_update.py` — blueprint
- templates + `static/css/future_issue_update.css`

## Dependencies

- `beautifulsoup4` для парсинга HTML-форм OJS (как в референсе)
