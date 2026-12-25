# Архивация статей будущего выпуска

Сервис берёт содержание будущего выпуска и отправляет в архив **все** статьи
этого выпуска. Отправитель не проверяется. Письмо не отправляется
(`unsuitableSubmission` + `send[skip]`).

| | |
|--|--|
| Web | `/services/archive-issue` |
| CLI | `archive_issue.py` |
| Домен | `ipsas/modules/archive_issue/` |
| Сценарий | `ipsas/services/archive_issue.py` |

---

## Вход

Ссылка на редакторское содержание будущего выпуска, например:

`https://journals.rcsi.science/0028-2421/editor/issueToc/27870`

Также принимается `…/editor/issueData/ID` — дальше открывается `issueToc`.

Учётки: `PLATFORM_USERNAME` / `PLATFORM_PASSWORD` (или `RCSI_*`).

---

## Алгоритм

1. Разобрать журнал и id выпуска из URL.
2. Открыть `/{journal}/editor/issueToc/{id}` и собрать все статьи содержания.
3. Для каждой статьи открыть `unsuitableSubmission` и отправить форму с «Пропустить».
4. После реальной архивации (если включена проверка) снова открыть содержание
   и убедиться, что статей больше нет.

По умолчанию — **dry-run**. Запись включается снятием галочки на форме или `--apply`.

Опубликованные выпуски через публичный `issue/view` не принимаются: нужна
редакторская ссылка.

---

## CLI

```bash
python archive_issue.py ^
  --issue-url https://journals.rcsi.science/0028-2421/editor/issueToc/27870

python archive_issue.py ^
  --issue-url https://journals.rcsi.science/0028-2421/editor/issueToc/27870 --apply
```

---

## Связанные файлы

```
ipsas/modules/archive_issue/
  parser.py
  service.py
  models.py
ipsas/services/archive_issue.py
ipsas/web/archive_issue.py
archive_issue.py
tests/test_archive_issue.py
```
