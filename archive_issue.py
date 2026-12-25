"""
Архивация всех статей будущего выпуска (issueToc), без фильтра отправителя.

Письмо не отправляется: на форме отклонения нажимается «Пропустить».
По умолчанию dry-run; для записи укажите --apply.

Примеры:
  python archive_issue.py --issue-url https://journals.rcsi.science/0028-2421/editor/issueToc/27870
  python archive_issue.py --issue-url https://journals.rcsi.science/0028-2421/editor/issueToc/27870 --apply
"""

from __future__ import annotations

import argparse
import sys

from ipsas.services.archive_issue import execute
from ipsas.utils.logger import setup_logger


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Архивация всех статей будущего выпуска без отправки email "
            "(кнопка «Пропустить»)."
        )
    )
    parser.add_argument(
        "--issue-url",
        required=True,
        help="Ссылка …/JOURNAL/editor/issueToc/ID",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Реально архивировать (по умолчанию только проверка)",
    )
    parser.add_argument(
        "--no-verify",
        action="store_true",
        help="Не проверять, что статьи исчезли из содержания выпуска",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    setup_logger()
    try:
        summary = execute(
            issue_url=args.issue_url,
            dry_run=not args.apply,
            verify=not args.no_verify,
        )
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 2

    mode = "dry-run" if summary["dry_run"] else "apply"
    print(
        f"{summary['journal']} / {summary['issue_id']}: "
        f"{mode}, всего {summary['total']}, "
        f"архив {summary['archived']}, dry-run {summary['dry_run_hits']}, "
        f"ошибки {summary['errors']}"
    )
    for row in summary["results"]:
        print(
            f"  {row['article_id']}: {row['status']} | {row['title'][:80]}"
        )
    return 1 if summary["errors"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
