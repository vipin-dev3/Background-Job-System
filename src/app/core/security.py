"""Security utilities for webhook HMAC signing and optional API key checks."""

import hashlib
import hmac

from fastapi import Header, HTTPException, status

from app.core.config import get_settings


def sign_webhook_payload(payload: bytes, secret: str) -> str:
    """Compute an HMAC-SHA256 hex digest prefixed with sha256= for webhook verification."""
    digest = hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def verify_webhook_signature(payload: bytes, signature: str, secret: str) -> bool:
    """Verify a webhook HMAC-SHA256 signature in constant time."""
    expected = sign_webhook_payload(payload, secret)
    return hmac.compare_digest(expected, signature)


async def verify_api_key(x_api_key: str | None = Header(default=None)) -> None:
    """Enforce X-API-Key header when API_KEY is configured in settings."""
    settings = get_settings()
    if not settings.api_key:
        return
    if not x_api_key or not hmac.compare_digest(x_api_key, settings.api_key):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing X-API-Key header",
        )
