"""Безопасная распаковка ZIP выпуска (XML + PDF)."""

from __future__ import annotations

from pathlib import Path

from ipsas.common.zip_safe import ZipLimits, extract_zip_safely

FUTURE_ISSUE_ZIP_LIMITS = ZipLimits(
    max_members=400,
    max_uncompressed_bytes=400 * 1024 * 1024,
    max_single_file_bytes=80 * 1024 * 1024,
    allowed_suffixes=(".xml", ".pdf"),
)


def unpack_issue_archive(zip_path: Path, extract_to: Path) -> Path:
    """Распаковать ZIP во ``extract_to``; вернуть каталог с содержимым."""
    extract_to.mkdir(parents=True, exist_ok=True)
    extract_zip_safely(
        zip_path,
        extract_to,
        limits=FUTURE_ISSUE_ZIP_LIMITS,
        suffixes=(".xml", ".pdf"),
    )
    return extract_to
