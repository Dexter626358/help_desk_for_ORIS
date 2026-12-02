"""Прогресс фоновой записи на платформу (файл в каталоге сессии)."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any


def progress_path(session_dir: Path) -> Path:
    return session_dir / "apply_progress.json"


def save_progress(session_dir: Path, **kwargs: Any) -> dict[str, Any]:
    path = progress_path(session_dir)
    data: dict[str, Any] = {}
    if path.is_file():
        try:
            loaded = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                data = loaded
        except (OSError, json.JSONDecodeError):
            data = {}
    data.update(kwargs)
    data["updated_at"] = time.time()
    if "started_at" not in data:
        data["started_at"] = time.time()
    done = int(data.get("done") or 0)
    total = int(data.get("total") or 0)
    if total > 0:
        data["percent"] = max(0, min(100, int(round(100.0 * done / total))))
    elif data.get("status") == "done":
        data["percent"] = 100
    else:
        data["percent"] = int(data.get("percent") or 0)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    tmp.replace(path)
    return data


def load_progress(session_dir: Path) -> dict[str, Any] | None:
    path = progress_path(session_dir)
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return data if isinstance(data, dict) else None


def clear_progress(session_dir: Path) -> None:
    try:
        progress_path(session_dir).unlink(missing_ok=True)
    except OSError:
        pass
