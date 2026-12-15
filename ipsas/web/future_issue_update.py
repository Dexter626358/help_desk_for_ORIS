"""Веб-сервис: обновление будущего выпуска из ZIP (XML + PDF)."""

from __future__ import annotations

import time
import uuid
from datetime import datetime

from flask import Blueprint, flash, jsonify, redirect, render_template, request, url_for
from werkzeug.utils import secure_filename

from ipsas.common.zip_safe import UnsafeZipError
from ipsas.config.settings import get_settings
from ipsas.jobs.executor import JobQueueFullError, submit_background
from ipsas.modules.eng_metadata.platform_auth import PlatformAuthError
from ipsas.modules.future_issue_update.present import (
    ACTION_LABELS,
    abstract_preview,
    plan_group_pills,
    plan_table_changes,
)
from ipsas.modules.future_issue_update.progress import save_progress
from ipsas.modules.future_issue_update.session import get_session_dir, is_safe_session_id
from ipsas.modules.future_issue_update import service as core
from ipsas.services import future_issue_update as orchestrator
from ipsas.utils.logger import get_logger
from ipsas.utils.operation_history import record_operation

logger = get_logger(__name__)

future_issue_update_bp = Blueprint(
    "future_issue_update", __name__, template_folder="templates"
)


def _redirect_upload():
    return redirect(url_for("future_issue_update.upload_page"))


def _redirect_review(session_id: str, anchor: str | None = None):
    url = url_for("future_issue_update.review_page", session_id=session_id)
    if anchor:
        url = f"{url}#{anchor}"
    return redirect(url)


@future_issue_update_bp.route("/future-issue-update")
def upload_page():
    settings = get_settings()
    return render_template(
        "future_issue_update.html",
        platform_apply_enabled=settings.platform_apply_enabled,
        platform_base_url=settings.platform_base_url,
        sandbox_base_url=settings.sandbox_base_url,
    )


@future_issue_update_bp.route("/future-issue-update/analyze", methods=["POST"])
def analyze():
    settings = get_settings()
    issue_url = (request.form.get("issue_url") or "").strip()
    if not issue_url:
        flash("Укажите ссылку на выпуск", "error")
        return _redirect_upload()

    if "zip_file" not in request.files:
        flash("Файл не был загружен", "error")
        return _redirect_upload()

    file = request.files["zip_file"]
    if not file or not file.filename:
        flash("Файл не выбран", "error")
        return _redirect_upload()
    if not file.filename.lower().endswith(".zip"):
        flash("Поддерживаются только ZIP-архивы", "error")
        return _redirect_upload()

    original = secure_filename(file.filename) or "archive.zip"
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    uid = uuid.uuid4().hex[:8]
    temp_zip = settings.temp_dir / f"{stamp}_{uid}_{original}"

    try:
        file.save(str(temp_zip))
        manifest = orchestrator.execute_analyze(issue_url=issue_url, zip_path=temp_zip)
        record_operation(
            tool="future_issue_update",
            title="Разбор будущего выпуска",
            status="ok",
            detail=(
                f"XML {manifest.get('xml_count')} · "
                f"платформа {manifest.get('platform_count')} · "
                f"{manifest.get('auth_kind')}"
            ),
            url=url_for(
                "future_issue_update.review_page",
                session_id=manifest["session_id"],
            ),
        )
        flash(
            f"Сопоставлено: {manifest.get('xml_count')} статей из XML "
            f"с {manifest.get('platform_count')} на платформе "
            f"({manifest.get('auth_kind')}).",
            "success",
        )
        return _redirect_review(manifest["session_id"])
    except UnsafeZipError as exc:
        logger.warning("Небезопасный ZIP future issue: %s", exc)
        flash("Архив отклонён политикой безопасности.", "error")
        return _redirect_upload()
    except (PlatformAuthError, ValueError) as exc:
        logger.warning("Future issue analyze: %s", exc)
        flash(str(exc) or "Не удалось разобрать выпуск.", "error")
        return _redirect_upload()
    except Exception as exc:
        logger.error("Future issue analyze failed: %s", exc, exc_info=True)
        flash("Ошибка разбора. Подробности в журнале сервера.", "error")
        return _redirect_upload()
    finally:
        try:
            temp_zip.unlink(missing_ok=True)
        except OSError:
            pass


@future_issue_update_bp.route("/future-issue-update/session/<session_id>")
def review_page(session_id: str):
    if not is_safe_session_id(session_id):
        flash("Сессия не найдена", "error")
        return _redirect_upload()
    try:
        ctx = core.review_context(session_id)
    except ValueError as exc:
        flash(str(exc), "error")
        return _redirect_upload()

    settings = get_settings()
    return render_template(
        "future_issue_update_review.html",
        abstract_preview=abstract_preview,
        platform_apply_enabled=settings.platform_apply_enabled,
        **ctx,
    )


@future_issue_update_bp.route(
    "/future-issue-update/session/<session_id>/decision", methods=["POST"]
)
def decision(session_id: str):
    if not is_safe_session_id(session_id):
        flash("Сессия не найдена", "error")
        return _redirect_upload()
    try:
        xml_index = int(request.form.get("xml_index") or "")
    except ValueError:
        flash("Некорректный индекс статьи", "error")
        return _redirect_review(session_id)
    action = (request.form.get("action") or "").strip()
    platform_id = (request.form.get("platform_id") or "").strip() or None
    try:
        core.decide(
            session_id,
            xml_index=xml_index,
            action=action,
            platform_id=platform_id,
        )
    except ValueError as exc:
        flash(str(exc), "error")
    return _redirect_review(session_id, anchor=f"row-{xml_index}")


@future_issue_update_bp.route(
    "/future-issue-update/session/<session_id>/confirm-definite", methods=["POST"]
)
def confirm_definite(session_id: str):
    if not is_safe_session_id(session_id):
        flash("Сессия не найдена", "error")
        return _redirect_upload()
    try:
        n = core.bulk_confirm_definite(session_id)
        flash(f"Подтверждено однозначных: {n}", "success" if n else "warning")
    except ValueError as exc:
        flash(str(exc), "error")
    return _redirect_review(session_id)


@future_issue_update_bp.route(
    "/future-issue-update/session/<session_id>/exclude-unconfirmed", methods=["POST"]
)
def exclude_unconfirmed(session_id: str):
    if not is_safe_session_id(session_id):
        flash("Сессия не найдена", "error")
        return _redirect_upload()
    try:
        n = core.bulk_exclude_unconfirmed(session_id)
        flash(f"Исключено: {n}", "success" if n else "warning")
    except ValueError as exc:
        flash(str(exc), "error")
    return _redirect_review(session_id)


def _wants_json() -> bool:
    if (request.form.get("ajax") or "").strip().lower() in {"1", "true", "yes"}:
        return True
    accept = (request.headers.get("Accept") or "").casefold()
    return "application/json" in accept


@future_issue_update_bp.route(
    "/future-issue-update/session/<session_id>/pdf", methods=["POST"]
)
def toggle_pdf(session_id: str):
    wants_json = _wants_json()
    if not is_safe_session_id(session_id):
        if wants_json:
            return jsonify({"ok": False, "error": "Сессия не найдена"}), 404
        flash("Сессия не найдена", "error")
        return _redirect_upload()
    try:
        xml_index = int(request.form.get("xml_index") or "")
    except ValueError:
        if wants_json:
            return jsonify({"ok": False, "error": "Некорректный индекс статьи"}), 400
        flash("Некорректный индекс статьи", "error")
        return _redirect_review(session_id)
    enabled = str(request.form.get("attach_pdf") or "") in {"1", "on", "true", "yes"}
    try:
        core.set_pdf_attach(session_id, xml_index, enabled)
    except ValueError as exc:
        if wants_json:
            return jsonify({"ok": False, "error": str(exc)}), 400
        flash(str(exc), "error")
        return _redirect_review(session_id, anchor=f"row-{xml_index}")
    if wants_json:
        return jsonify(
            {
                "ok": True,
                "xml_index": xml_index,
                "pdf_checked": enabled,
            }
        )
    return _redirect_review(session_id, anchor=f"row-{xml_index}")


@future_issue_update_bp.route("/future-issue-update/session/<session_id>/dry-run")
def dry_run_page(session_id: str):
    if not is_safe_session_id(session_id):
        flash("Сессия не найдена", "error")
        return _redirect_upload()
    try:
        ctx = core.dry_run_context(session_id)
    except ValueError as exc:
        flash(str(exc), "error")
        return _redirect_upload()
    if not ctx["can_preview"]:
        flash("Сначала разрешите все проблемные соответствия", "error")
        return _redirect_review(session_id)

    settings = get_settings()
    return render_template(
        "future_issue_update_dry_run.html",
        action_labels=ACTION_LABELS,
        plan_group_pills=plan_group_pills,
        plan_table_changes=plan_table_changes,
        platform_apply_enabled=settings.platform_apply_enabled,
        ok=request.args.get("ok"),
        error=request.args.get("error"),
        **ctx,
    )


def _run_apply_job(*, session_id: str, issue_url: str) -> None:
    history_url = f"/services/future-issue-update/session/{session_id}/dry-run"
    try:
        result = orchestrator.execute_apply(session_id=session_id, issue_url=issue_url)
        record_operation(
            tool="future_issue_update",
            title="Обновление будущего выпуска",
            status="ok",
            detail=result.get("message") or "",
            url=history_url,
        )
    except ValueError as exc:
        logger.warning("Future issue apply: %s", exc)
        record_operation(
            tool="future_issue_update",
            title="Обновление будущего выпуска",
            status="error",
            detail=str(exc)[:240],
            url=history_url,
        )
    except Exception as exc:
        logger.error("Future issue apply failed: %s", exc, exc_info=True)
        try:
            save_progress(
                get_session_dir(session_id),
                status="error",
                stage="error",
                message="Ошибка записи. Подробности в журнале сервера.",
                error=str(exc),
            )
        except Exception:
            logger.debug("Не удалось сохранить ошибку прогресса", exc_info=True)
        record_operation(
            tool="future_issue_update",
            title="Обновление будущего выпуска",
            status="error",
            detail=str(exc)[:240],
            url=history_url,
        )


@future_issue_update_bp.route(
    "/future-issue-update/session/<session_id>/apply", methods=["POST"]
)
def apply(session_id: str):
    if not is_safe_session_id(session_id):
        flash("Сессия не найдена", "error")
        return _redirect_upload()
    settings = get_settings()
    if not settings.platform_apply_enabled:
        flash(
            "Запись на платформу выключена (PLATFORM_APPLY_ENABLED=0).",
            "error",
        )
        return redirect(
            url_for("future_issue_update.dry_run_page", session_id=session_id)
        )
    try:
        prepared = core.prepare_apply(session_id)
        issue_url = str(prepared.get("issue_url") or "")
        if not prepared.get("already_running"):
            try:
                submit_background(
                    _run_apply_job,
                    session_id=session_id,
                    issue_url=issue_url,
                )
            except JobQueueFullError as exc:
                save_progress(
                    get_session_dir(session_id),
                    status="error",
                    stage="error",
                    message=str(exc),
                    error=str(exc),
                )
                flash(str(exc), "error")
                return redirect(
                    url_for("future_issue_update.dry_run_page", session_id=session_id)
                )
        return redirect(
            url_for("future_issue_update.apply_progress_page", session_id=session_id)
        )
    except ValueError as exc:
        flash(str(exc), "error")
        return redirect(
            url_for(
                "future_issue_update.dry_run_page",
                session_id=session_id,
                error=str(exc)[:200],
            )
        )
    except Exception as exc:
        logger.error("Future issue apply start failed: %s", exc, exc_info=True)
        flash("Не удалось запустить обновление.", "error")
        return _redirect_review(session_id)


@future_issue_update_bp.route(
    "/future-issue-update/session/<session_id>/apply/progress"
)
def apply_progress_page(session_id: str):
    if not is_safe_session_id(session_id):
        flash("Сессия не найдена", "error")
        return _redirect_upload()
    progress = core.get_apply_progress(session_id)
    if not progress:
        flash("Прогресс обновления не найден", "error")
        return redirect(
            url_for("future_issue_update.dry_run_page", session_id=session_id)
        )
    if progress.get("status") == "done":
        return redirect(
            url_for(
                "future_issue_update.dry_run_page",
                session_id=session_id,
                ok="1",
            )
        )
    return render_template(
        "future_issue_update_progress.html",
        session_id=session_id,
        progress=progress,
    )


@future_issue_update_bp.route(
    "/future-issue-update/session/<session_id>/apply/status"
)
def apply_status(session_id: str):
    if not is_safe_session_id(session_id):
        return jsonify({"status": "not_found"}), 404
    progress = core.get_apply_progress(session_id)
    if not progress:
        return jsonify({"status": "not_found"}), 404

    status = str(progress.get("status") or "running")
    started_at = float(progress.get("started_at") or time.time())
    elapsed_s = int(max(0.0, time.time() - started_at))
    done = int(progress.get("done") or 0)
    total = int(progress.get("total") or 0)
    percent = int(progress.get("percent") or 0)
    payload = {
        "status": status,
        "stage": progress.get("stage") or "",
        "message": progress.get("message") or "",
        "current": int(progress.get("current") or 0),
        "done": done,
        "total": total,
        "percent": percent,
        "article_id": progress.get("article_id") or "",
        "xml_index": progress.get("xml_index"),
        "elapsed_s": elapsed_s,
        "error": progress.get("error") or "",
    }
    if status == "done":
        payload["redirect"] = url_for(
            "future_issue_update.dry_run_page",
            session_id=session_id,
            ok="1",
        )
    return jsonify(payload)
