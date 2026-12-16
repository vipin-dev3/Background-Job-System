"""Unit tests for core config, logging, security, and error handling."""

import json
import logging

import httpx
import pytest

from app.core.config import Settings
from app.core.errors import AppError, ErrorCode
from app.core.logging import bind_log_context, clear_log_context, configure_logging, get_logger
from app.core.security import sign_webhook_payload, verify_webhook_signature
from app.main import create_app


@pytest.mark.unit
def test_settings_defaults() -> None:
    settings = Settings()
    assert settings.app_name == "async-job-system"
    assert settings.job_default_max_retries == 3
    assert settings.is_production is False


@pytest.mark.unit
def test_webhook_hmac_signing_and_verification() -> None:
    payload = b'{"job_id":"123","status":"SUCCESS"}'
    secret = "super-secret"
    sig = sign_webhook_payload(payload, secret)
    assert sig.startswith("sha256=")
    assert verify_webhook_signature(payload, sig, secret) is True
    assert verify_webhook_signature(payload, "sha256=invalid", secret) is False


@pytest.mark.unit
def test_structured_json_logging_includes_bound_ids(capsys: pytest.CaptureFixture[str]) -> None:
    clear_log_context()
    configure_logging(log_level="INFO", log_json=True)
    # Re-point root handler to current sys.stdout captured by capsys
    root = logging.getLogger()
    for handler in root.handlers:
        if isinstance(handler, logging.StreamHandler):
            import sys

            handler.setStream(sys.stdout)

    bind_log_context(correlation_id="corr-42", job_id="job-99")
    log = get_logger("test.logger")
    log.info("job_event", progress=50)
    clear_log_context()

    out = capsys.readouterr().out.strip().splitlines()[-1]
    parsed = json.loads(out)
    assert parsed["event"] == "job_event"
    assert parsed["correlation_id"] == "corr-42"
    assert parsed["job_id"] == "job-99"
    assert parsed["progress"] == 50


@pytest.mark.unit
async def test_app_error_handler_and_correlation_header() -> None:
    app = create_app(Settings(log_json=False))

    @app.get("/boom")
    async def boom() -> None:
        raise AppError(
            "Broker down",
            code=ErrorCode.BROKER_UNAVAILABLE,
            status_code=503,
            details={"service": "redis"},
        )

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        docs = await client.get("/openapi.json")
        assert docs.status_code == 200
        assert "X-Correlation-ID" in docs.headers

        err = await client.get("/boom", headers={"X-Correlation-ID": "corr-123"})
        assert err.status_code == 503
        assert err.headers["X-Correlation-ID"] == "corr-123"
        body = err.json()
        assert body["error"]["code"] == "BROKER_UNAVAILABLE"
        assert body["error"]["message"] == "Broker down"
        assert body["error"]["details"] == {"service": "redis"}
        assert body["error"]["correlation_id"] == "corr-123"
