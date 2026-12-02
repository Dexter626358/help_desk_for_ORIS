"""Сессии на диске: pickle Job + manifest.json."""

from __future__ import annotations

import json
import pickle
import re
import secrets
from pathlib import Path
from typing import Any

from ipsas.config.settings import get_settings
from ipsas.modules.future_issue_update.pipeline import Job

_SESSION_ID_RE = re.compile(r"^[A-Za-z0-9_-]{16,64}$")
_SESSIONS_SUBDIR = "future_issue_update_sessions"


def is_safe_session_id(session_id: str) -> bool:
    return bool(session_id and _SESSION_ID_RE.fullmatch(session_id))


def sessions_root() -> Path:
    root = get_settings().temp_dir / _SESSIONS_SUBDIR
    root.mkdir(parents=True, exist_ok=True)
    return root


def get_session_dir(session_id: str) -> Path:
    if not is_safe_session_id(session_id):
        raise ValueError("Некорректный идентификатор сессии")
    path = (sessions_root() / session_id).resolve()
    root = sessions_root().resolve()
    if not str(path).startswith(str(root)):
        raise ValueError("Некорректный путь сессии")
    return path


def create_session_id() -> str:
    return secrets.token_urlsafe(24)


def create_session_dir() -> tuple[str, Path]:
    session_id = create_session_id()
    path = get_session_dir(session_id)
    path.mkdir(parents=True, exist_ok=False)
    (path / "extract").mkdir(parents=True, exist_ok=True)
    return session_id, path


def manifest_path(session_dir: Path) -> Path:
    return session_dir / "manifest.json"


def job_path(session_dir: Path) -> Path:
    return session_dir / "job.pkl"


def save_manifest(session_dir: Path, data: dict[str, Any]) -> None:
    manifest_path(session_dir).write_text(
        json.dumps(data, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )


def load_manifest(session_dir: Path) -> dict[str, Any]:
    path = manifest_path(session_dir)
    if not path.is_file():
        raise ValueError("Сессия не найдена")
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("Повреждённый manifest сессии")
    return raw


def save_job(session_dir: Path, job: Job) -> None:
    job_path(session_dir).write_bytes(pickle.dumps(job, protocol=pickle.HIGHEST_PROTOCOL))


def load_job(session_dir: Path) -> Job:
    path = job_path(session_dir)
    if not path.is_file():
        raise ValueError("Данные сопоставления не найдены")
    job = pickle.loads(path.read_bytes())
    if not isinstance(job, Job):
        raise ValueError("Повреждённый файл задания")
    return job
