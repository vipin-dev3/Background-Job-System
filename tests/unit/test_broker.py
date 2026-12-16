"""Unit tests for CeleryTaskDispatcher using fakeredis and mocked Celery send_task."""

import uuid
from unittest.mock import MagicMock

import fakeredis
import pytest
import redis

from app.domain.job_states import JobPriority
from app.services.broker import BrokerUnavailableError, CeleryTaskDispatcher


@pytest.mark.unit
def test_celery_task_dispatcher_with_fakeredis(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_redis = fakeredis.FakeRedis()
    fake_redis.rpush("high", "item1", "item2")
    fake_redis.rpush("default", "item3")

    monkeypatch.setattr("app.services.broker.redis.Redis.from_url", lambda *_a, **_kw: fake_redis)

    dispatcher = CeleryTaskDispatcher("redis://localhost:6379/0")
    assert dispatcher.ping_broker() is True
    assert dispatcher.get_queue_depths() == {"high": 2, "default": 1, "low": 0}

    mock_result = MagicMock()
    mock_result.id = "celery-id-42"
    sent: list[dict[str, object]] = []

    def fake_send_task(name: str, **kwargs: object) -> MagicMock:
        sent.append({"name": name, **kwargs})
        return mock_result

    monkeypatch.setattr("app.services.broker.celery_app.send_task", fake_send_task)
    job_id = uuid.uuid4()
    task_id = dispatcher.enqueue_job(job_id, priority=JobPriority.HIGH, correlation_id="corr-1")
    assert task_id == "celery-id-42"
    assert sent[0]["queue"] == "high"

    revoked: list[str] = []
    monkeypatch.setattr(
        "app.services.broker.celery_app.control.revoke",
        lambda tid, **_kw: revoked.append(tid),
    )
    dispatcher.revoke_task(task_id)
    assert revoked == ["celery-id-42"]


@pytest.mark.unit
def test_celery_task_dispatcher_handles_redis_outage(monkeypatch: pytest.MonkeyPatch) -> None:
    def raise_conn_error(*_args: object, **_kwargs: object) -> object:
        raise redis.exceptions.ConnectionError("Connection refused")

    monkeypatch.setattr("app.services.broker.celery_app.send_task", raise_conn_error)
    dispatcher = CeleryTaskDispatcher("redis://localhost:6379/0")

    with pytest.raises(BrokerUnavailableError):
        dispatcher.enqueue_job(uuid.uuid4(), priority=JobPriority.DEFAULT)

    broken_client = MagicMock()
    broken_client.ping.side_effect = redis.exceptions.ConnectionError("down")
    broken_client.llen.side_effect = redis.exceptions.ConnectionError("down")
    monkeypatch.setattr(
        "app.services.broker.redis.Redis.from_url", lambda *_a, **_kw: broken_client
    )
    assert dispatcher.ping_broker() is False
    assert dispatcher.get_queue_depths() == {"high": 0, "default": 0, "low": 0}
