"""Pluggable file storage backend with upload validation and safe path handling."""

import re
import shutil
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from fastapi import UploadFile, status

from app.core.errors import AppError, ErrorCode

_SAFE_FILENAME_RE = re.compile(r"[^A-Za-z0-9._-]+")


@dataclass(frozen=True)
class StoredFile:
    """Metadata describing a persisted input or output file."""

    relative_path: str
    absolute_path: Path
    filename: str
    size_bytes: int
    content_type: str | None


@dataclass(frozen=True)
class FileTypePolicy:
    """Allowed extensions and MIME prefixes for a job type."""

    extensions: frozenset[str]
    mime_types: frozenset[str]


DEFAULT_FILE_POLICIES: dict[str, FileTypePolicy] = {
    "csv_report": FileTypePolicy(
        extensions=frozenset({".csv", ".txt"}),
        mime_types=frozenset(
            {"text/csv", "text/plain", "application/csv", "application/vnd.ms-excel"}
        ),
    ),
    "image_thumbnail": FileTypePolicy(
        extensions=frozenset({".png", ".jpg", ".jpeg", ".webp"}),
        mime_types=frozenset({"image/png", "image/jpeg", "image/webp"}),
    ),
}


def sanitize_filename(filename: str | None) -> str:
    """Strip directory components and unsafe characters from an uploaded filename."""
    raw = Path(filename or "upload.bin").name
    cleaned = _SAFE_FILENAME_RE.sub("_", raw).strip("._")
    return cleaned or "upload.bin"


class StorageBackend(Protocol):
    """Abstract storage interface allowing local filesystem or object-store backends."""

    async def save_upload(
        self,
        job_id: uuid.UUID,
        upload: UploadFile,
        *,
        job_type: str,
        max_size_bytes: int,
    ) -> StoredFile: ...

    def save_output_bytes(
        self,
        job_id: uuid.UUID,
        filename: str,
        data: bytes,
        *,
        content_type: str,
    ) -> StoredFile: ...

    def resolve_path(self, relative_path: str) -> Path: ...

    def delete_job_directory(self, job_id: uuid.UUID) -> None: ...


class LocalStorageBackend:
    """Local filesystem storage backend isolated under `base_dir/<job_id>/`."""

    def __init__(
        self,
        base_dir: Path,
        policies: dict[str, FileTypePolicy] | None = None,
    ) -> None:
        self.base_dir = base_dir.resolve()
        self.base_dir.mkdir(parents=True, exist_ok=True)
        self.policies = policies or DEFAULT_FILE_POLICIES

    def _validate_file_type(self, filename: str, content_type: str | None, job_type: str) -> None:
        policy = self.policies.get(job_type)
        if policy is None:
            return
        ext = Path(filename).suffix.lower()
        if ext not in policy.extensions:
            raise AppError(
                f"Unsupported file extension '{ext or '(none)'}' for job type '{job_type}'",
                code=ErrorCode.INVALID_FILE_TYPE,
                status_code=status.HTTP_415_UNSUPPORTED_MEDIA_TYPE,
                details={"allowed_extensions": sorted(policy.extensions)},
            )
        if (
            content_type
            and content_type != "application/octet-stream"
            and content_type.split(";")[0].strip().lower() not in policy.mime_types
        ):
            raise AppError(
                f"Unsupported content type '{content_type}' for job type '{job_type}'",
                code=ErrorCode.INVALID_FILE_TYPE,
                status_code=status.HTTP_415_UNSUPPORTED_MEDIA_TYPE,
                details={"allowed_content_types": sorted(policy.mime_types)},
            )

    async def save_upload(
        self,
        job_id: uuid.UUID,
        upload: UploadFile,
        *,
        job_type: str,
        max_size_bytes: int,
    ) -> StoredFile:
        safe_name = sanitize_filename(upload.filename)
        self._validate_file_type(safe_name, upload.content_type, job_type)

        job_input_dir = self.base_dir / str(job_id) / "input"
        job_input_dir.mkdir(parents=True, exist_ok=True)
        dest = (job_input_dir / safe_name).resolve()

        total_bytes = 0
        chunk_size = 64 * 1024
        try:
            with dest.open("wb") as out_file:
                while chunk := await upload.read(chunk_size):
                    total_bytes += len(chunk)
                    if total_bytes > max_size_bytes:
                        raise AppError(
                            f"Uploaded file exceeds maximum allowed size of {max_size_bytes} bytes",
                            code=ErrorCode.FILE_TOO_LARGE,
                            status_code=status.HTTP_413_CONTENT_TOO_LARGE,
                            details={"max_size_bytes": max_size_bytes},
                        )
                    out_file.write(chunk)
        except Exception:
            if dest.exists():
                dest.unlink(missing_ok=True)
            raise

        if total_bytes == 0:
            dest.unlink(missing_ok=True)
            raise AppError(
                "Uploaded file must not be empty",
                code=ErrorCode.VALIDATION_ERROR,
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            )

        rel = dest.relative_to(self.base_dir).as_posix()
        return StoredFile(
            relative_path=rel,
            absolute_path=dest,
            filename=safe_name,
            size_bytes=total_bytes,
            content_type=upload.content_type,
        )

    def save_output_bytes(
        self,
        job_id: uuid.UUID,
        filename: str,
        data: bytes,
        *,
        content_type: str,
    ) -> StoredFile:
        safe_name = sanitize_filename(filename)
        job_output_dir = self.base_dir / str(job_id) / "output"
        job_output_dir.mkdir(parents=True, exist_ok=True)
        dest = (job_output_dir / safe_name).resolve()
        dest.write_bytes(data)
        rel = dest.relative_to(self.base_dir).as_posix()
        return StoredFile(
            relative_path=rel,
            absolute_path=dest,
            filename=safe_name,
            size_bytes=len(data),
            content_type=content_type,
        )

    def resolve_path(self, relative_path: str) -> Path:
        candidate = (self.base_dir / relative_path).resolve()
        if not candidate.is_relative_to(self.base_dir):
            raise AppError(
                "Invalid storage path",
                code=ErrorCode.VALIDATION_ERROR,
                status_code=status.HTTP_400_BAD_REQUEST,
            )
        return candidate

    def delete_job_directory(self, job_id: uuid.UUID) -> None:
        job_dir = (self.base_dir / str(job_id)).resolve()
        if job_dir.is_relative_to(self.base_dir) and job_dir.exists():
            shutil.rmtree(job_dir, ignore_errors=True)
