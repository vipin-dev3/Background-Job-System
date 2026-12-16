"""Unit tests for LocalStorageBackend validation and path safety."""

import io
import uuid
from pathlib import Path

import pytest
from fastapi import UploadFile
from starlette.datastructures import Headers

from app.core.errors import AppError, ErrorCode
from app.services.storage import LocalStorageBackend, sanitize_filename


def _make_upload(filename: str, content: bytes, content_type: str = "text/csv") -> UploadFile:
    return UploadFile(
        file=io.BytesIO(content),
        filename=filename,
        headers=Headers({"content-type": content_type}),
    )


@pytest.mark.unit
def test_sanitize_filename_strips_traversal() -> None:
    assert sanitize_filename("../../etc/passwd") == "passwd"
    assert sanitize_filename("my report (1).csv") == "my_report_1_.csv"
    assert sanitize_filename(None) == "upload.bin"


@pytest.mark.unit
async def test_save_upload_and_output_roundtrip(tmp_path: Path) -> None:
    storage = LocalStorageBackend(tmp_path)
    job_id = uuid.uuid4()
    upload = _make_upload("sales.csv", b"col1,col2\n1,2\n")

    stored = await storage.save_upload(
        job_id, upload, job_type="csv_report", max_size_bytes=1024
    )
    assert stored.filename == "sales.csv"
    assert stored.size_bytes == 14
    assert storage.resolve_path(stored.relative_path).read_bytes() == b"col1,col2\n1,2\n"

    out = storage.save_output_bytes(
        job_id, "report.json", b'{"rows": 1}', content_type="application/json"
    )
    assert storage.resolve_path(out.relative_path).read_bytes() == b'{"rows": 1}'

    storage.delete_job_directory(job_id)
    assert not (tmp_path / str(job_id)).exists()


@pytest.mark.unit
async def test_save_upload_rejects_oversized_empty_and_bad_type(tmp_path: Path) -> None:
    storage = LocalStorageBackend(tmp_path)
    job_id = uuid.uuid4()

    with pytest.raises(AppError) as exc_type:
        await storage.save_upload(
            job_id,
            _make_upload("malware.exe", b"mz", "application/x-msdownload"),
            job_type="csv_report",
            max_size_bytes=1024,
        )
    assert exc_type.value.code == ErrorCode.INVALID_FILE_TYPE

    with pytest.raises(AppError) as exc_size:
        await storage.save_upload(
            job_id,
            _make_upload("big.csv", b"a" * 200),
            job_type="csv_report",
            max_size_bytes=50,
        )
    assert exc_size.value.code == ErrorCode.FILE_TOO_LARGE

    with pytest.raises(AppError) as exc_empty:
        await storage.save_upload(
            job_id,
            _make_upload("empty.csv", b""),
            job_type="csv_report",
            max_size_bytes=1024,
        )
    assert exc_empty.value.code == ErrorCode.VALIDATION_ERROR


@pytest.mark.unit
def test_resolve_path_blocks_traversal(tmp_path: Path) -> None:
    storage = LocalStorageBackend(tmp_path)
    with pytest.raises(AppError) as exc:
        storage.resolve_path("../../outside.txt")
    assert exc.value.code == ErrorCode.VALIDATION_ERROR
