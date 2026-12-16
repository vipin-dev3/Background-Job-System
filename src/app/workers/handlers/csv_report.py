"""CSV validation, summary statistics, and JSON/HTML report generation handler."""

import csv
import html
import json
import statistics
import time
from typing import Any

from app.domain.exceptions import PermanentJobError, TransientJobError
from app.workers.handlers.base import HandlerResult, JobContext, JobHandler


def _is_number(value: str) -> float | None:
    try:
        return float(value)
    except ValueError:
        return None


def _simulate_if_requested(ctx: JobContext) -> None:
    """Allow controlled failure/latency injection via job options for testing and demos."""
    sleep_seconds = float(ctx.options.get("sleep_seconds", 0) or 0)
    if sleep_seconds > 0:
        deadline = time.monotonic() + sleep_seconds
        while time.monotonic() < deadline:
            ctx.check_cancelled()
            time.sleep(min(0.25, max(0.0, deadline - time.monotonic())))

    sim = ctx.options.get("simulate_error")
    if sim == "transient":
        raise TransientJobError(
            "Simulated transient downstream failure", error_code="SIMULATED_TRANSIENT"
        )
    if sim == "permanent":
        raise PermanentJobError(
            "Simulated permanent validation failure", error_code="SIMULATED_PERMANENT"
        )


def _compute_csv_stats(rows: list[dict[str, str]], fieldnames: list[str]) -> dict[str, Any]:
    columns_summary: dict[str, dict[str, Any]] = {}
    for col in fieldnames:
        values = [row.get(col, "") for row in rows]
        non_empty = [v.strip() for v in values if v is not None and v.strip() != ""]
        null_count = len(values) - len(non_empty)

        numeric_values: list[float] = []
        for v in non_empty:
            num = _is_number(v)
            if num is None:
                numeric_values = []
                break
            numeric_values.append(num)

        col_stats: dict[str, Any] = {
            "non_null_count": len(non_empty),
            "null_count": null_count,
            "unique_count": len(set(non_empty)),
        }
        if numeric_values:
            col_stats["type"] = "numeric"
            col_stats["min"] = min(numeric_values)
            col_stats["max"] = max(numeric_values)
            col_stats["sum"] = round(sum(numeric_values), 4)
            col_stats["mean"] = round(statistics.fmean(numeric_values), 4)
        else:
            col_stats["type"] = "categorical"
            col_stats["sample_values"] = non_empty[:5]
        columns_summary[col] = col_stats

    return {
        "row_count": len(rows),
        "column_count": len(fieldnames),
        "columns": columns_summary,
    }


def _render_html_report(job_id: str, filename: str, summary: dict[str, Any]) -> str:
    rows_html = []
    for col_name, stats in summary["columns"].items():
        details = (
            f"min={stats['min']}, max={stats['max']}, mean={stats['mean']}"
            if stats["type"] == "numeric"
            else f"unique={stats['unique_count']}"
        )
        rows_html.append(
            "<tr>"
            f"<td>{html.escape(col_name)}</td>"
            f"<td>{html.escape(stats['type'])}</td>"
            f"<td>{stats['non_null_count']}</td>"
            f"<td>{stats['null_count']}</td>"
            f"<td>{html.escape(details)}</td>"
            "</tr>"
        )
    table_body = "\n".join(rows_html)
    return (
        "<!DOCTYPE html><html><head><meta charset='utf-8'>"
        f"<title>CSV Report - {html.escape(filename)}</title>"
        "<style>body{font-family:sans-serif;margin:2rem;}table{border-collapse:collapse;width:100%;}"
        "th,td{border:1px solid #ddd;padding:8px;text-align:left;}th{background:#f4f4f4;}</style>"
        "</head><body>"
        f"<h1>CSV Summary Report</h1><p><strong>Job ID:</strong> {html.escape(job_id)}</p>"
        f"<p><strong>File:</strong> {html.escape(filename)} | "
        f"<strong>Rows:</strong> {summary['row_count']} | "
        f"<strong>Columns:</strong> {summary['column_count']}</p>"
        "<table><thead><tr><th>Column</th><th>Type</th><th>Non-Null</th>"
        "<th>Nulls</th><th>Summary</th></tr></thead>"
        f"<tbody>{table_body}</tbody></table></body></html>"
    )


class CsvReportHandler(JobHandler):
    """Validates CSV files, computes summary statistics, and emits JSON & HTML reports."""

    job_type = "csv_report"

    def execute(self, ctx: JobContext) -> HandlerResult:
        ctx.check_cancelled()
        ctx.report_progress(10)
        _simulate_if_requested(ctx)

        try:
            raw_text = ctx.input_path.read_text(encoding="utf-8")
        except UnicodeDecodeError as exc:
            raise PermanentJobError(
                "CSV file must be valid UTF-8 text", error_code="INVALID_CSV_ENCODING"
            ) from exc

        lines = [line for line in raw_text.splitlines() if line.strip() != ""]
        if not lines:
            raise PermanentJobError("CSV file contains no rows", error_code="EMPTY_CSV")

        reader = csv.DictReader(lines)
        if not reader.fieldnames or any(f is None or f.strip() == "" for f in reader.fieldnames):
            raise PermanentJobError(
                "CSV header row is missing or contains empty column names",
                error_code="INVALID_CSV_HEADER",
            )

        rows: list[dict[str, str]] = []
        for idx, row in enumerate(reader, start=2):
            if None in row:
                raise PermanentJobError(
                    f"Malformed CSV row {idx}: unexpected extra columns",
                    error_code="MALFORMED_CSV_ROW",
                )
            rows.append(row)

        if not rows:
            raise PermanentJobError(
                "CSV contains a header but zero data rows", error_code="NO_CSV_DATA_ROWS"
            )

        ctx.check_cancelled()
        ctx.report_progress(50)

        fieldnames = list(reader.fieldnames)
        summary = _compute_csv_stats(rows, fieldnames)
        report_payload = {
            "job_id": str(ctx.job_id),
            "source_file": ctx.input_path.name,
            **summary,
        }

        ctx.report_progress(80)
        json_bytes = json.dumps(report_payload, indent=2).encode("utf-8")
        html_bytes = _render_html_report(
            str(ctx.job_id), ctx.input_path.name, summary
        ).encode("utf-8")

        json_stored = ctx.storage.save_output_bytes(
            ctx.job_id,
            "report.json",
            json_bytes,
            content_type="application/json",
        )
        html_stored = ctx.storage.save_output_bytes(
            ctx.job_id,
            "report.html",
            html_bytes,
            content_type="text/html",
        )

        output_format = str(ctx.options.get("format", "json")).lower()
        primary = html_stored if output_format == "html" else json_stored

        ctx.report_progress(95)
        return HandlerResult(
            output_relative_path=primary.relative_path,
            output_content_type=primary.content_type or "application/json",
            metadata={
                "row_count": summary["row_count"],
                "column_count": summary["column_count"],
                "columns": fieldnames,
                "artifacts": {
                    "json": json_stored.relative_path,
                    "html": html_stored.relative_path,
                },
            },
        )
