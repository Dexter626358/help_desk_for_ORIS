"""Доменный сервис: analyze / решения / apply для сессии."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from ipsas.common.ssrf import assert_safe_fetch_url
from ipsas.modules.future_issue_update.archive import unpack_issue_archive
from ipsas.modules.future_issue_update.config import AppConfig, load_config
from ipsas.modules.future_issue_update.models import Decision
from ipsas.modules.future_issue_update.pipeline import (
    Job,
    PlatformHttpClient,
    analyze,
    apply_decision,
    confirm_all_definite,
    exclude_unconfirmed,
    rebuild_plan,
    toggle_pdf,
)
from ipsas.modules.future_issue_update.platform.writer import (
    IssueWriter,
    WriteAbortedError,
    WriteDisabledError,
)
from ipsas.modules.future_issue_update.present import (
    build_rows,
    counts,
    format_summary,
    platform_only,
)
from ipsas.modules.future_issue_update.progress import load_progress, save_progress
from ipsas.modules.future_issue_update.session import (
    create_session_dir,
    get_session_dir,
    load_job,
    load_manifest,
    save_job,
    save_manifest,
)
from ipsas.utils.logger import get_logger

logger = get_logger(__name__)


def validate_issue_url(issue_url: str) -> str:
    url = (issue_url or "").strip()
    if not url:
        raise ValueError("Укажите ссылку на выпуск (issueToc / issueData)")
    parsed = urlparse(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("Ссылка на выпуск должна быть абсолютным http(s) URL")
    assert_safe_fetch_url(url, resolve_dns=True)
    return url


def base_url_from_issue(issue_url: str) -> str:
    parsed = urlparse(issue_url)
    return f"{parsed.scheme}://{parsed.netloc}"


def _job_stats(job: Job) -> dict[str, int]:
    rows = build_rows(
        job.xml_issue,
        job.platform_issue,
        job.matches,
        field_overrides=job.field_overrides,
    )
    only = platform_only(job.platform_issue, job.matches)
    return counts(rows, len(only))


def _refresh_manifest_stats(session_dir: Path, manifest: dict[str, Any], job: Job) -> None:
    manifest["stats"] = _job_stats(job)
    save_manifest(session_dir, manifest)


def run_analyze(
    *,
    issue_url: str,
    zip_path: Path,
    client: PlatformHttpClient,
    auth_kind: str,
    allow_write: bool,
) -> dict[str, Any]:
    """Распаковать ZIP, сопоставить статьи, сохранить сессию."""
    url = validate_issue_url(issue_url)
    base = base_url_from_issue(url)
    cfg = load_config(base_url=base, allow_write=allow_write)

    session_id, session_dir = create_session_dir()
    extract_dir = session_dir / "extract"
    unpack_issue_archive(zip_path, extract_dir)

    job = analyze(url, extract_dir, client=client, config=cfg)
    job.auth_kind = auth_kind
    job.config = cfg
    save_job(session_dir, job)

    stats = _job_stats(job)
    manifest = {
        "session_id": session_id,
        "issue_url": url,
        "auth_kind": auth_kind,
        "job_id": job.job_id,
        "xml_path": job.xml_path,
        "pdf_dir": job.pdf_dir,
        "xml_count": len(job.xml_issue.articles),
        "platform_count": len(job.platform_issue.articles),
        "stats": stats,
        "applied": False,
        "apply_message": "",
    }
    save_manifest(session_dir, manifest)
    return manifest


def _session_bundle(session_id: str) -> tuple[Path, dict[str, Any], Job]:
    session_dir = get_session_dir(session_id)
    if not session_dir.is_dir():
        raise ValueError("Сессия не найдена")
    manifest = load_manifest(session_dir)
    job = load_job(session_dir)
    return session_dir, manifest, job


def review_context(session_id: str) -> dict[str, Any]:
    session_dir, manifest, job = _session_bundle(session_id)
    rows = build_rows(
        job.xml_issue,
        job.platform_issue,
        job.matches,
        field_overrides=job.field_overrides,
    )
    only = platform_only(job.platform_issue, job.matches)
    stats = counts(rows, len(only))
    blocking = int(stats.get("blocking") or 0)
    update_n = int(stats.get("will_update") or 0)
    allow_write = bool(job.config and job.config.safety.allow_write)
    return {
        "session_id": session_id,
        "manifest": manifest,
        "job": job,
        "rows": rows,
        "platform_only_articles": only,
        "stats": stats,
        "summary": format_summary(stats),
        "can_preview": blocking == 0,
        "can_apply": allow_write
        and blocking == 0
        and update_n > 0
        and not manifest.get("applied"),
        "session_dir": session_dir,
    }


def decide(
    session_id: str,
    *,
    xml_index: int,
    action: str,
    platform_id: str | None = None,
) -> None:
    session_dir, manifest, job = _session_bundle(session_id)
    action = (action or "").strip().lower()
    if action == "confirm":
        apply_decision(job, xml_index, Decision.CONFIRM)
    elif action == "unconfirm":
        apply_decision(job, xml_index, Decision.AUTO, user_confirmed=False)
    elif action == "exclude":
        apply_decision(job, xml_index, Decision.EXCLUDE)
    elif action == "unlink":
        apply_decision(job, xml_index, Decision.REJECT)
    elif action == "manual":
        apply_decision(job, xml_index, Decision.MANUAL, platform_id)
    else:
        raise ValueError(f"Неизвестное действие: {action}")
    save_job(session_dir, job)
    _refresh_manifest_stats(session_dir, manifest, job)


def bulk_confirm_definite(session_id: str) -> int:
    session_dir, manifest, job = _session_bundle(session_id)
    n = confirm_all_definite(job)
    save_job(session_dir, job)
    _refresh_manifest_stats(session_dir, manifest, job)
    return n


def bulk_exclude_unconfirmed(session_id: str) -> int:
    session_dir, manifest, job = _session_bundle(session_id)
    n = exclude_unconfirmed(job)
    save_job(session_dir, job)
    _refresh_manifest_stats(session_dir, manifest, job)
    return n


def set_pdf_attach(session_id: str, xml_index: int, enabled: bool) -> None:
    session_dir, manifest, job = _session_bundle(session_id)
    toggle_pdf(job, xml_index, enabled)
    save_job(session_dir, job)
    _refresh_manifest_stats(session_dir, manifest, job)


def dry_run_context(session_id: str) -> dict[str, Any]:
    ctx = review_context(session_id)
    job: Job = ctx["job"]
    rebuild_plan(job)
    plans = sorted(
        job.plan.article_plans,
        key=lambda p: next(
            (
                a.pages_from or 10**9
                for a in job.xml_issue.articles
                if a.xml_index == p.xml_index
            ),
            10**9,
        ),
    )
    ctx["article_plans"] = plans
    ctx["planned_requests"] = job.plan.planned_requests
    ctx["plan_warnings"] = job.plan.warnings
    return ctx


def get_apply_progress(session_id: str) -> dict[str, Any] | None:
    session_dir = get_session_dir(session_id)
    if not session_dir.is_dir():
        return None
    return load_progress(session_dir)


def prepare_apply(session_id: str) -> dict[str, Any]:
    """Проверить готовность к записи и инициализировать прогресс."""
    session_dir, manifest, job = _session_bundle(session_id)
    if manifest.get("applied"):
        raise ValueError("Обновление для этой сессии уже выполнено")
    existing = load_progress(session_dir)
    if existing and existing.get("status") == "running":
        return {
            "session_id": session_id,
            "already_running": True,
            "progress": existing,
            "issue_url": manifest.get("issue_url") or job.issue_url,
        }

    stats = _job_stats(job)
    if int(stats.get("blocking") or 0) > 0:
        raise ValueError(
            "Есть неразрешённые соответствия — сначала подтвердите или исключите статьи"
        )
    total = int(stats.get("will_update") or 0)
    if total <= 0:
        raise ValueError("Нет подтверждённых статей для обновления")

    progress = save_progress(
        session_dir,
        status="running",
        stage="queued",
        message="Очередь: подготовка к отправке…",
        current=0,
        total=total,
        done=0,
        percent=0,
        error="",
        article_id="",
        xml_index=None,
    )
    return {
        "session_id": session_id,
        "already_running": False,
        "progress": progress,
        "issue_url": manifest.get("issue_url") or job.issue_url,
        "total": total,
    }


def apply_updates(
    session_id: str,
    *,
    client: PlatformHttpClient,
    allow_write: bool,
) -> dict[str, Any]:
    session_dir, manifest, job = _session_bundle(session_id)
    if manifest.get("applied"):
        raise ValueError("Обновление для этой сессии уже выполнено")

    stats = _job_stats(job)
    if int(stats.get("blocking") or 0) > 0:
        raise ValueError(
            "Есть неразрешённые соответствия — сначала подтвердите или исключите статьи"
        )
    total = int(stats.get("will_update") or 0)
    if total <= 0:
        raise ValueError("Нет подтверждённых статей для обновления")

    cfg: AppConfig = job.config or load_config(
        base_url=base_url_from_issue(job.issue_url),
        allow_write=allow_write,
    )
    cfg.safety.allow_write = bool(allow_write)
    job.config = cfg
    rebuild_plan(job)

    def _on_progress(payload: dict[str, Any]) -> None:
        save_progress(
            session_dir,
            status="running",
            stage=str(payload.get("stage") or "article"),
            message=str(payload.get("message") or ""),
            current=int(payload.get("current") or 0),
            total=int(payload.get("total") or total),
            done=int(payload.get("done") or 0),
            article_id=str(payload.get("article_id") or ""),
            xml_index=payload.get("xml_index"),
            error="",
        )

    save_progress(
        session_dir,
        status="running",
        stage="prepare",
        message="Готовлю план обновления…",
        current=0,
        total=total,
        done=0,
        percent=0,
        error="",
    )

    writer = IssueWriter(client, cfg)
    try:
        results = writer.execute(
            job.platform_issue,
            job.plan,
            pdf_dir=job.pdf_dir,
            on_progress=_on_progress,
        )
    except WriteDisabledError as exc:
        save_progress(
            session_dir,
            status="error",
            stage="error",
            message=str(exc),
            error=str(exc),
        )
        raise ValueError(str(exc)) from exc
    except WriteAbortedError as exc:
        logger.error("Запись прервана: %s", exc, exc_info=True)
        save_progress(
            session_dir,
            status="error",
            stage="error",
            message=f"Запись прервана: {exc}",
            error=str(exc),
        )
        raise ValueError(f"Запись прервана: {exc}") from exc
    except Exception as exc:
        logger.error("Запись завершилась ошибкой: %s", exc, exc_info=True)
        save_progress(
            session_dir,
            status="error",
            stage="error",
            message=str(exc),
            error=str(exc),
        )
        raise

    message = f"Обновлено объектов: {len(results)}"
    manifest["applied"] = True
    manifest["apply_message"] = message
    manifest["apply_results"] = results
    save_manifest(session_dir, manifest)
    save_job(session_dir, job)
    save_progress(
        session_dir,
        status="done",
        stage="done",
        message=message,
        current=total,
        total=total,
        done=total,
        percent=100,
        error="",
        results=results,
    )
    return {"ok": True, "message": message, "results": results}
