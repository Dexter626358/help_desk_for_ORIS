"""Оркестрация: auth платформа/песочница → analyze / apply."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlparse

from ipsas.config.settings import Settings, get_settings
from ipsas.modules.eng_metadata.platform_auth import (
    PlatformAuthError,
    ensure_platform_auth,
)
from ipsas.modules.future_issue_update import service as core
from ipsas.modules.future_issue_update.progress import save_progress
from ipsas.modules.future_issue_update.session import get_session_dir
from ipsas.modules.sandbox_journal_setup.auth import ensure_sandbox_auth
from ipsas.utils.logger import get_logger

logger = get_logger(__name__)

AuthKind = Literal["sandbox", "platform"]


def _host(url: str) -> str:
    return (urlparse(url).netloc or "").casefold()


def is_sandbox_host(base_url: str, sandbox_base_url: str) -> bool:
    host = _host(base_url)
    sandbox_host = _host(sandbox_base_url)
    if not host:
        return False
    if sandbox_host and host == sandbox_host:
        return True
    return "f23g45" in host


def resolve_auth_kind(base_url: str, settings: Settings) -> AuthKind:
    if is_sandbox_host(base_url, settings.sandbox_base_url):
        return "sandbox"
    host = _host(base_url)
    platform_host = _host(settings.platform_base_url) or "journals.rcsi.science"
    if host == platform_host or host == "journals.rcsi.science":
        return "platform"
    raise ValueError(
        f"Хост «{host or '—'}» не поддерживается. "
        f"Укажите ссылку на песочницу ({settings.sandbox_base_url}) "
        f"или платформу ({settings.platform_base_url})."
    )


def _make_auth(issue_url: str, settings: Settings):
    base_url = core.base_url_from_issue(issue_url)
    auth_kind = resolve_auth_kind(base_url, settings)
    if auth_kind == "sandbox":
        if not (settings.sandbox_gate_username and settings.sandbox_gate_password):
            raise ValueError(
                "Для песочницы задайте SANDBOX_GATE_* / SANDBOX_USER1_* в .env"
            )
        if not (settings.sandbox_ojs_username and settings.sandbox_ojs_password):
            raise ValueError(
                "Для песочницы задайте SANDBOX_OJS_* / SANDBOX_USER2_* в .env"
            )
        auth = ensure_sandbox_auth(
            base_url=base_url,
            gate_username=settings.sandbox_gate_username,
            gate_password=settings.sandbox_gate_password,
            ojs_username=settings.sandbox_ojs_username,
            ojs_password=settings.sandbox_ojs_password,
            cookie_file=settings.sandbox_cookie_file,
            timeout=float(settings.request_timeout),
        )
    else:
        if not settings.platform_username or not settings.platform_password:
            raise ValueError(
                "Задайте PLATFORM_USERNAME / PLATFORM_PASSWORD "
                "(или RCSI_USERNAME / RCSI_PASSWORD) в .env"
            )
        auth = ensure_platform_auth(
            username=settings.platform_username,
            password=settings.platform_password,
            base_url=base_url,
            cookie_file=settings.platform_cookie_file,
            timeout=float(settings.request_timeout),
            ssl_verify=bool(settings.platform_ssl_verify),
        )
    auth.base_url = base_url
    return auth_kind, auth


def execute_analyze(*, issue_url: str, zip_path: Path) -> dict[str, Any]:
    settings = get_settings()
    try:
        auth_kind, auth = _make_auth(issue_url, settings)
        return core.run_analyze(
            issue_url=issue_url,
            zip_path=zip_path,
            client=auth,
            auth_kind=auth_kind,
            allow_write=bool(settings.platform_apply_enabled),
        )
    except PlatformAuthError as exc:
        raise ValueError(f"Ошибка доступа: {exc}") from exc


def execute_apply(*, session_id: str, issue_url: str) -> dict[str, Any]:
    settings = get_settings()
    if not settings.platform_apply_enabled:
        raise ValueError(
            "Запись на платформу выключена (PLATFORM_APPLY_ENABLED=0). "
            "Доступен только предпросмотр плана."
        )
    session_dir = get_session_dir(session_id)
    try:
        save_progress(
            session_dir,
            status="running",
            stage="auth",
            message="Авторизация на платформе…",
            error="",
        )
        _auth_kind, auth = _make_auth(issue_url, settings)
        return core.apply_updates(
            session_id,
            client=auth,
            allow_write=True,
        )
    except PlatformAuthError as exc:
        message = f"Ошибка доступа: {exc}"
        save_progress(
            session_dir,
            status="error",
            stage="error",
            message=message,
            error=message,
        )
        raise ValueError(message) from exc
    except ValueError as exc:
        save_progress(
            session_dir,
            status="error",
            stage="error",
            message=str(exc),
            error=str(exc),
        )
        raise
    except Exception as exc:
        logger.error("Future issue apply failed: %s", exc, exc_info=True)
        save_progress(
            session_dir,
            status="error",
            stage="error",
            message=str(exc),
            error=str(exc),
        )
        raise
