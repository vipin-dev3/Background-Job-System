"""End-to-end live demo script against the running Docker Compose stack.

Demonstrates:
1. Health check
2. Submitting CSV report + image thumbnail jobs
3. Idempotent duplicate submission
4. Polling status until SUCCESS and downloading outputs
5. Killing a worker mid-task (`docker compose kill -s SIGKILL worker`) and proving
   `acks_late` requeues the job on a surviving worker with zero job loss.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import time
import uuid
from pathlib import Path

import httpx

ROOT_DIR = Path(__file__).resolve().parent.parent
SAMPLE_CSV = ROOT_DIR / "sample_data" / "valid_sales.csv"
SAMPLE_IMG = ROOT_DIR / "sample_data" / "sample_image.png"


def wait_for_api(client: httpx.Client, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            resp = client.get("/health")
            if resp.status_code == 200 and resp.json().get("status") == "ok":
                return
        except httpx.HTTPError:
            pass
        time.sleep(1.0)
    raise RuntimeError("API did not become healthy within timeout")


def poll_job(client: httpx.Client, job_id: str, timeout: float = 45.0) -> dict[str, object]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        resp = client.get(f"/jobs/{job_id}")
        resp.raise_for_status()
        data: dict[str, object] = resp.json()
        status = data["status"]
        print(f"  [poll] job={job_id} status={status} progress={data['progress']}%")
        if status in {"SUCCESS", "FAILED", "DEAD_LETTER", "CANCELLED"}:
            return data
        time.sleep(1.0)
    raise TimeoutError(f"Job {job_id} did not finish within {timeout}s")


def _find_active_worker_pid(job_id: str) -> tuple[str, int] | None:
    raw = subprocess.check_output(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "api",
            "celery",
            "-A",
            "app.workers.celery_app:celery_app",
            "inspect",
            "active",
            "--json",
        ],
        cwd=ROOT_DIR,
        text=True,
    )
    active = json.loads(raw)
    for worker_name, tasks in active.items():
        container_id = worker_name.split("@", 1)[-1]
        for task in tasks:
            if job_id in (task.get("args") or []):
                worker_pid = task.get("worker_pid")
                if isinstance(worker_pid, int):
                    return container_id, worker_pid
    return None


def main() -> None:
    parser = argparse.ArgumentParser(description="Run live Async Background Job System demo.")
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument(
        "--skip-kill-demo",
        action="store_true",
        help="Skip Docker worker SIGKILL recovery demo",
    )
    args = parser.parse_args()

    with httpx.Client(base_url=args.base_url, timeout=15.0) as client:
        print("1. Checking /health ...")
        wait_for_api(client)
        print("   Health:", json.dumps(client.get("/health").json()))

        print("\n2. Submitting CSV report job with Idempotency-Key ...")
        idem_key = f"demo-csv-{uuid.uuid4().hex[:8]}"
        with SAMPLE_CSV.open("rb") as f:
            r1 = client.post(
                "/jobs",
                files={"file": ("valid_sales.csv", f, "text/csv")},
                data={"job_type": "csv_report", "priority": "high"},
                headers={"Idempotency-Key": idem_key},
            )
        r1.raise_for_status()
        csv_job_id = r1.json()["job_id"]
        print("   Submitted:", r1.json())

        print("\n3. Re-submitting with same Idempotency-Key (expect duplicate=True) ...")
        with SAMPLE_CSV.open("rb") as f:
            r_dup = client.post(
                "/jobs",
                files={"file": ("valid_sales.csv", f, "text/csv")},
                data={"job_type": "csv_report", "priority": "high"},
                headers={"Idempotency-Key": idem_key},
            )
        r_dup.raise_for_status()
        print("   Duplicate check:", r_dup.json())
        assert r_dup.json()["duplicate"] is True
        assert r_dup.json()["job_id"] == csv_job_id

        csv_done = poll_job(client, csv_job_id)
        assert csv_done["status"] == "SUCCESS"
        res_bytes = client.get(f"/jobs/{csv_job_id}/result").content
        print("   Downloaded CSV report summary:", json.loads(res_bytes)["row_count"], "rows")

        if SAMPLE_IMG.exists():
            print("\n4. Submitting image thumbnail job ...")
            with SAMPLE_IMG.open("rb") as f:
                r_img = client.post(
                    "/jobs",
                    files={"file": ("sample_image.png", f, "image/png")},
                    data={
                        "job_type": "image_thumbnail",
                        "priority": "default",
                        "options": '{"max_width": 128, "max_height": 128}',
                    },
                )
            r_img.raise_for_status()
            img_job_id = r_img.json()["job_id"]
            img_done = poll_job(client, img_job_id)
            assert img_done["status"] == "SUCCESS"
            print("   Thumbnail metadata:", img_done["result_metadata"])

        if not args.skip_kill_demo:
            print("\n5. Scaling workers to 2 and demonstrating SIGKILL mid-task recovery ...")
            subprocess.run(
                ["docker", "compose", "up", "-d", "--scale", "worker=2"],
                cwd=ROOT_DIR,
                check=True,
            )
            time.sleep(3.0)
            with SAMPLE_CSV.open("rb") as f:
                r_crash = client.post(
                    "/jobs",
                    files={"file": ("crash_test.csv", f, "text/csv")},
                    data={
                        "job_type": "csv_report",
                        "priority": "high",
                        "options": '{"sleep_seconds": 6}',
                    },
                )
            r_crash.raise_for_status()
            crash_job_id = r_crash.json()["job_id"]
            print(f"   Submitted long job {crash_job_id}; waiting until PROCESSING...")
            for _ in range(30):
                st = client.get(f"/jobs/{crash_job_id}").json()["status"]
                if st == "PROCESSING":
                    break
                time.sleep(0.5)

            target = _find_active_worker_pid(crash_job_id)
            if target is not None:
                container_id, worker_pid = target
                print(
                    f"   Killing worker process PID {worker_pid} in {container_id} with SIGKILL ..."
                )
                subprocess.run(
                    [
                        "docker",
                        "exec",
                        container_id,
                        "python",
                        "-c",
                        f"import os, signal; os.kill({worker_pid}, signal.SIGKILL)",
                    ],
                    check=True,
                )
            else:
                ps_out = (
                    subprocess.check_output(
                        ["docker", "compose", "ps", "-q", "worker"],
                        cwd=ROOT_DIR,
                        text=True,
                    )
                    .strip()
                    .splitlines()
                )
                if ps_out:
                    victim = ps_out[0]
                    print(f"   Killing worker container {victim[:12]} with SIGKILL ...")
                    subprocess.run(["docker", "kill", "-s", "SIGKILL", victim], check=True)
                    subprocess.run(
                        ["docker", "compose", "up", "-d", "--scale", "worker=2"],
                        cwd=ROOT_DIR,
                        check=True,
                    )

            recovered = poll_job(client, crash_job_id, timeout=60.0)
            print(
                f"   Recovered job final state: {recovered['status']} "
                f"(attempts={recovered['attempts']})"
            )

        print("\n6. Final /metrics snapshot:")
        print(json.dumps(client.get("/metrics").json(), indent=2))


if __name__ == "__main__":
    main()
