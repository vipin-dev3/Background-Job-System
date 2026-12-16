"""Runnable script demonstrating failure scenarios against a running API."""

from __future__ import annotations

import argparse
import json
import time
import uuid
from pathlib import Path

import httpx

ROOT_DIR = Path(__file__).resolve().parents[2]
VALID_CSV = ROOT_DIR / "sample_data" / "valid_sales.csv"
MALFORMED_CSV = ROOT_DIR / "sample_data" / "malformed.csv"


def _poll(client: httpx.Client, job_id: str, timeout: float = 45.0) -> dict[str, object]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        data: dict[str, object] = client.get(f"/jobs/{job_id}").json()
        if data["status"] in {"SUCCESS", "FAILED", "DEAD_LETTER", "CANCELLED"}:
            return data
        time.sleep(1.0)
    raise TimeoutError(f"Timed out waiting for job {job_id}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Demonstrate failure scenarios on live API.")
    parser.add_argument("--base-url", default="http://localhost:8000")
    args = parser.parse_args()

    with httpx.Client(base_url=args.base_url, timeout=15.0) as client:
        # 1. Permanent failure (malformed CSV -> FAILED immediately, 1 attempt)
        print("[Scenario] Permanent validation error (malformed CSV)...")
        with MALFORMED_CSV.open("rb") as f:
            r_perm = client.post(
                "/jobs",
                files={"file": ("malformed.csv", f, "text/csv")},
                data={"job_type": "csv_report"},
            )
        r_perm.raise_for_status()
        perm_job = _poll(client, r_perm.json()["job_id"])
        summary = {k: perm_job[k] for k in ("id", "status", "attempts", "error_code")}
        print("  Result:", json.dumps(summary))

        # 2. Exhausted transient retries -> DEAD_LETTER
        print("\n[Scenario] Transient error exhausting retries -> DEAD_LETTER...")
        with VALID_CSV.open("rb") as f:
            r_dlq = client.post(
                "/jobs",
                files={"file": ("valid_sales.csv", f, "text/csv")},
                data={
                    "job_type": "csv_report",
                    "options": '{"simulate_error": "transient"}',
                },
            )
        r_dlq.raise_for_status()
        dlq_job = _poll(client, r_dlq.json()["job_id"], timeout=60.0)
        print(
            "  Result:",
            json.dumps(
                {
                    k: dlq_job[k]
                    for k in ("id", "status", "attempts", "error_code", "dead_letter_reason")
                }
            ),
        )

        # 3. Manual retry of DEAD_LETTER -> CANCEL demo
        print("\n[Scenario] Manual retry of DEAD_LETTER job followed by cancel...")
        dlq_id = str(dlq_job["id"])
        r_retry = client.post(f"/jobs/{dlq_id}/retry")
        r_retry.raise_for_status()
        print("  Retried:", r_retry.json())

        # 4. Idempotency key deduplication
        print("\n[Scenario] Duplicate submission with Idempotency-Key...")
        key = f"fail-demo-{uuid.uuid4().hex[:6]}"
        for i in range(2):
            with VALID_CSV.open("rb") as f:
                r = client.post(
                    "/jobs",
                    files={"file": ("valid_sales.csv", f, "text/csv")},
                    data={"job_type": "csv_report"},
                    headers={"Idempotency-Key": key},
                )
            data = r.json()
            print(f"  Attempt {i + 1}: job_id={data['job_id']} duplicate={data['duplicate']}")


if __name__ == "__main__":
    main()
