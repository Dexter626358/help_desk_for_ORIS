"""Веб-сервис: архивация всех статей будущего выпуска."""

from __future__ import annotations

import csv
import re
import time
from datetime import datetime
from pathlib import Path

from flask import (
    Blueprint,
    flash,
    redirect,
    render_template,
    request,
    send_file,
    url_for,
)

from ipsas.config.settings import get_settings
from ipsas.services.archive_issue import execute as archive_issue_execute
from ipsas.utils.logger import get_logger
from ipsas.utils.operation_history import record_operation
from ipsas.utils.temp_files import safe_temp_path

logger = get_logger(__name__)

archive_issue_bp = Blueprint(
    "archive_issue", __name__, template_folder="templates"
)

_SAFE_REPORT_RE = re.compile(r"^archive_issue_[A-Za-z0-9._\-]+_\d{8}_\d{6}\.csv$")


def _write_report_csv(path: Path, results: list[dict]) -> None:
    with path.open("w", encoding="utf-8-sig", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(
            [
                "journal",
                "issue_id",
                "article_id",
                "title",
                "sender",
                "status",
                "message",
            ]
        )
        for row in results:
            writer.writerow(
                [
                    row.get("journal", ""),
                    row.get("issue_id", ""),
                    row.get("article_id", ""),
                    row.get("title", ""),
                    row.get("sender", ""),
                    row.get("status", ""),
                    row.get("message", ""),
                ]
            )


@archive_issue_bp.route("/archive-issue")
def archive_page():
    return render_template("archive_issue.html")


@archive_issue_bp.route("/archive-issue/process", methods=["POST"])
def process_archive():
    issue_url = (request.form.get("issue_url") or "").strip()
    dry_run = (request.form.get("dry_run") or "").strip().lower() in {
        "1",
        "true",
        "on",
        "yes",
    }
    verify = (request.form.get("verify") or "").strip().lower() in {
        "1",
        "true",
        "on",
        "yes",
    }

    if not issue_url:
        flash("Укажите ссылку на будущий выпуск (issueToc)", "error")
        return redirect(url_for("archive_issue.archive_page"))

    t0 = time.perf_counter()
    try:
        summary = archive_issue_execute(
            issue_url=issue_url,
            dry_run=dry_run,
            verify=verify,
        )
    except ValueError as exc:
        flash(str(exc), "error")
        return redirect(url_for("archive_issue.archive_page"))
    except Exception as exc:  # noqa: BLE001
        logger.error("archive_issue failed: %s", exc, exc_info=True)
        flash(
            "Не удалось выполнить обработку. Подробности в журнале сервера.",
            "error",
        )
        return redirect(url_for("archive_issue.archive_page"))

    elapsed = time.perf_counter() - t0
    settings = get_settings()
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    journal = str(summary.get("journal") or "journal")
    issue_id = str(summary.get("issue_id") or "issue")
    safe_journal = (
        re.sub(r"[^A-Za-z0-9._\-]+", "_", journal).strip("._-")[:40] or "journal"
    )
    report_name = f"archive_issue_{safe_journal}_{issue_id}_{stamp}.csv"
    report_path = safe_temp_path(settings.temp_dir, report_name)
    csv_name = None
    if report_path is not None:
        try:
            _write_report_csv(report_path, list(summary.get("results") or []))
            csv_name = report_name
        except OSError as exc:
            logger.warning("Не удалось записать CSV-отчёт: %s", exc)

    status = "ok" if summary.get("errors", 0) == 0 else "warning"
    detail = (
        f"{summary.get('journal')} / {summary.get('issue_id')}: "
        f"всего {summary.get('total')}, архив {summary.get('archived')}, "
        f"dry-run {summary.get('dry_run_hits')}, ошибки {summary.get('errors')} "
        f"({elapsed:.1f} с)"
    )
    record_operation(
        tool="archive_issue",
        title="Архивация статей будущего выпуска",
        status=status,
        detail=detail,
        url=url_for("archive_issue.archive_page"),
    )

    if dry_run:
        flash(
            f"Проверка без изменений: к архивации {summary.get('dry_run_hits')}, "
            f"ошибок {summary.get('errors')}.",
            "success" if summary.get("errors", 0) == 0 else "warning",
        )
    else:
        flash(
            f"Готово: заархивировано {summary.get('archived')}, "
            f"ошибок {summary.get('errors')}.",
            "success" if summary.get("errors", 0) == 0 else "warning",
        )

    return render_template(
        "archive_issue_result.html",
        summary=summary,
        elapsed=elapsed,
        csv_name=csv_name,
    )


@archive_issue_bp.route("/archive-issue/download/<filename>")
def download_report(filename: str):
    if not _SAFE_REPORT_RE.fullmatch(filename):
        flash("Файл отчёта не найден", "error")
        return redirect(url_for("archive_issue.archive_page"))
    settings = get_settings()
    path = safe_temp_path(settings.temp_dir, filename)
    if path is None or not path.is_file():
        flash("Файл отчёта не найден или устарел", "error")
        return redirect(url_for("archive_issue.archive_page"))
    return send_file(
        path,
        mimetype="text/csv; charset=utf-8",
        as_attachment=True,
        download_name=filename,
    )
