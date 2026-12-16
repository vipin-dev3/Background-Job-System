"""Unit tests for pluggable CSV and image thumbnail handlers."""

import json
import uuid
from pathlib import Path

import pytest
from PIL import Image

from app.domain.exceptions import PermanentJobError, TransientJobError
from app.services.storage import LocalStorageBackend
from app.workers.handlers.base import JobContext
from app.workers.handlers.csv_report import CsvReportHandler
from app.workers.handlers.image_thumbnail import ImageThumbnailHandler
from app.workers.handlers.registry import build_default_registry


@pytest.mark.unit
def test_csv_report_handler_computes_stats_and_outputs_json_and_html(tmp_path: Path) -> None:
    storage = LocalStorageBackend(tmp_path)
    job_id = uuid.uuid4()
    csv_path = tmp_path / "sales.csv"
    csv_path.write_text("region,units,price\nus,10,5.5\neu,20,4.5\napac,,10.0\n", encoding="utf-8")

    progress_updates: list[int] = []
    ctx = JobContext(
        job_id=job_id,
        input_path=csv_path,
        storage=storage,
        options={"format": "json"},
        report_progress=progress_updates.append,
        check_cancelled=lambda: None,
    )
    result = CsvReportHandler().execute(ctx)

    assert result.output_content_type == "application/json"
    assert result.metadata["row_count"] == 3
    assert result.metadata["column_count"] == 3
    assert progress_updates == [10, 50, 80, 95]

    raw_json = storage.resolve_path(result.output_relative_path).read_text(encoding="utf-8")
    payload = json.loads(raw_json)
    assert payload["columns"]["price"]["type"] == "numeric"
    assert payload["columns"]["price"]["sum"] == 20.0
    assert payload["columns"]["units"]["null_count"] == 1
    assert payload["columns"]["region"]["type"] == "categorical"

    html_path = storage.resolve_path(result.metadata["artifacts"]["html"])
    assert "CSV Summary Report" in html_path.read_text(encoding="utf-8")


@pytest.mark.unit
def test_csv_report_handler_rejects_malformed_and_simulates_errors(tmp_path: Path) -> None:
    storage = LocalStorageBackend(tmp_path)
    handler = CsvReportHandler()

    bad_csv = tmp_path / "bad.csv"
    bad_csv.write_text("a,b\n1,2,3\n", encoding="utf-8")
    with pytest.raises(PermanentJobError) as exc_malformed:
        handler.execute(
            JobContext(
                job_id=uuid.uuid4(),
                input_path=bad_csv,
                storage=storage,
                options={},
                report_progress=lambda _: None,
                check_cancelled=lambda: None,
            )
        )
    assert exc_malformed.value.error_code == "MALFORMED_CSV_ROW"

    valid_csv = tmp_path / "ok.csv"
    valid_csv.write_text("a\n1\n", encoding="utf-8")
    with pytest.raises(TransientJobError):
        handler.execute(
            JobContext(
                job_id=uuid.uuid4(),
                input_path=valid_csv,
                storage=storage,
                options={"simulate_error": "transient"},
                report_progress=lambda _: None,
                check_cancelled=lambda: None,
            )
        )


@pytest.mark.unit
def test_image_thumbnail_handler_resizes_and_validates(tmp_path: Path) -> None:
    storage = LocalStorageBackend(tmp_path)
    job_id = uuid.uuid4()
    img_path = tmp_path / "source.png"
    Image.new("RGB", (800, 400), color="navy").save(img_path, format="PNG")

    ctx = JobContext(
        job_id=job_id,
        input_path=img_path,
        storage=storage,
        options={"max_width": 200, "max_height": 200},
        report_progress=lambda _: None,
        check_cancelled=lambda: None,
    )
    result = ImageThumbnailHandler().execute(ctx)
    assert result.output_content_type == "image/png"
    assert result.metadata["original_size"] == {"width": 800, "height": 400}
    assert result.metadata["thumbnail_size"] == {"width": 200, "height": 100}

    bad_img = tmp_path / "corrupt.png"
    bad_img.write_bytes(b"not-an-image")
    with pytest.raises(PermanentJobError) as exc_bad:
        ImageThumbnailHandler().execute(
            JobContext(
                job_id=uuid.uuid4(),
                input_path=bad_img,
                storage=storage,
                options={},
                report_progress=lambda _: None,
                check_cancelled=lambda: None,
            )
        )
    assert exc_bad.value.error_code == "INVALID_IMAGE"


@pytest.mark.unit
def test_default_registry_resolves_registered_handlers() -> None:
    registry = build_default_registry()
    assert registry.supported_types() == frozenset({"csv_report", "image_thumbnail"})
    assert registry.get("csv_report").job_type == "csv_report"
    with pytest.raises(PermanentJobError):
        registry.get("nonexistent")
