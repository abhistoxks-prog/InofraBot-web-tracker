"""Tests for Milestone M8a: IP-pinned HMAC WebhookDispatcher, circuit breaker, DeliveryWorker."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import socket
import typing
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import httpcore
import httpx
import pytest
from cryptography.fernet import Fernet, MultiFernet

from core.models.domain import (
    StoryEventType,
    WebhookStatus,
    WebhookSubscription,
)
from core.models.events import MatchEventMessage, ScrapeTriggerEvent
from integrations.http.client import SSRFHttpClient
from tests.fakes.queue import FakeQueueAdapter
from tests.fakes.storage import FakeStorageAdapter


class _InMemoryStream(httpcore.AsyncNetworkStream):
    def __init__(self, response_bytes: bytes, recorded_writes: list[bytes]) -> None:
        self._buf = response_bytes
        self._pos = 0
        self._recorded_writes = recorded_writes

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        _ = timeout
        if self._pos >= len(self._buf):
            return b""
        chunk = self._buf[self._pos : self._pos + max_bytes]
        self._pos += len(chunk)
        return chunk

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        _ = timeout
        self._recorded_writes.append(buffer)

    async def aclose(self) -> None:
        return None

    async def start_tls(
        self,
        ssl_context: Any,
        server_hostname: str | None = None,
        timeout: float | None = None,
    ) -> httpcore.AsyncNetworkStream:
        _ = (ssl_context, server_hostname, timeout)
        return self

    def get_extra_info(self, info: str) -> Any:
        _ = info
        return None


class _RecordingNetworkBackend(httpcore.AsyncNetworkBackend):
    def __init__(self, raw_http_response: bytes) -> None:
        self.raw_http_response = raw_http_response
        self.connect_calls: list[tuple[str, int]] = []
        self.recorded_writes: list[bytes] = []

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: typing.Iterable[Any] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        _ = (timeout, local_address, socket_options)
        self.connect_calls.append((host, port))
        return _InMemoryStream(self.raw_http_response, self.recorded_writes)

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: typing.Iterable[Any] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        raise NotImplementedError

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)


def _make_subscription(
    storage: FakeStorageAdapter,
    *,
    tenant_id: UUID | None = None,
    target_url: str = "https://hooks.example.com/inofra",
    secret: str = "whsec_super_secret_value",
    event_types: list[StoryEventType] | None = None,
    topic_ids: list[UUID] | None = None,
    status: WebhookStatus = WebhookStatus.ACTIVE,
    consecutive_failures: int = 0,
) -> WebhookSubscription:
    return WebhookSubscription(
        id=uuid4(),
        tenant_id=tenant_id or uuid4(),
        target_url=target_url,
        secret_encrypted=storage.encrypt_secret(secret),
        event_types=event_types or [StoryEventType.NEW_STORY, StoryEventType.STORY_CORROBORATED],
        topic_ids=topic_ids or [],
        status=status,
        consecutive_failures=consecutive_failures,
        created_at=datetime.now(UTC),
    )


def _make_match_event(
    *,
    tenant_id: UUID,
    topic_id: UUID,
    event_type: StoryEventType = StoryEventType.NEW_STORY,
) -> MatchEventMessage:
    return MatchEventMessage(
        id=uuid4(),
        tenant_id=tenant_id,
        topic_id=topic_id,
        source_id=uuid4(),
        story_cluster_id=uuid4(),
        scrape_trigger_id=uuid4(),
        event_type=event_type,
        canonical_url="https://news.example.com/tsmc-n2",
        title="TSMC N2 Ramp Accelerates",
        snippet="New fab schedule announced.",
        confidence=0.92,
        matched_tier=2,
        matched_keywords=["TSMC"],
        created_at=datetime.now(UTC),
    )


def _make_scrape_trigger() -> ScrapeTriggerEvent:
    return ScrapeTriggerEvent(
        trigger_id=uuid4(),
        dedup_key=hashlib.sha256(b"https://news.example.com/tsmc-n2|NEW_URL").hexdigest(),
        canonical_url="https://news.example.com/tsmc-n2",
        trigger_reason="NEW_URL",
        source_id=uuid4(),
        created_at=datetime.now(UTC),
    )


# ---------------------------------------------------------------------------
# 1. Canonical HMAC-SHA256 Signing & Headers
# ---------------------------------------------------------------------------


def test_compute_hmac_signature_canonical_format() -> None:
    from integrations.delivery.webhook import compute_hmac_signature

    secret = "whsec_test_12345"
    timestamp = 1733696000
    raw_body = b'{"event":"NEW_STORY","id":"abc"}'

    expected_hex = hmac.new(
        secret.encode("utf-8"),
        f"{timestamp}.".encode() + raw_body,
        hashlib.sha256,
    ).hexdigest()

    assert compute_hmac_signature(secret, timestamp, raw_body) == f"sha256={expected_hex}"
    assert compute_hmac_signature(secret, str(timestamp), raw_body.decode("utf-8")) == (
        f"sha256={expected_hex}"
    )


async def test_webhook_dispatcher_decrypts_rotated_secret_pins_ip_and_signs_wire_body(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from integrations.delivery.webhook import WebhookDispatcher, compute_hmac_signature

    old_key = Fernet.generate_key()
    new_key = Fernet.generate_key()
    old_storage = FakeStorageAdapter(fernet=MultiFernet([Fernet(old_key)]))
    rotated_storage = FakeStorageAdapter(fernet=MultiFernet([Fernet(new_key), Fernet(old_key)]))

    plaintext_secret = "whsec_rotated_secret"
    sub = _make_subscription(old_storage, secret=plaintext_secret)
    await rotated_storage.create_webhook(sub)

    def _fail_os_dns(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("WebhookDispatcher via SSRFHttpClient must not perform 2nd OS DNS")

    monkeypatch.setattr(socket, "getaddrinfo", _fail_os_dns)

    raw_resp = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
    backend = _RecordingNetworkBackend(raw_resp)

    captured_sni: list[str | None] = []
    orig_start_tls = _InMemoryStream.start_tls

    async def _spy_start_tls(
        self: _InMemoryStream,
        ssl_context: Any,
        server_hostname: str | None = None,
        timeout: float | None = None,
    ) -> httpcore.AsyncNetworkStream:
        captured_sni.append(server_hostname)
        return await orig_start_tls(self, ssl_context, server_hostname, timeout)

    monkeypatch.setattr(_InMemoryStream, "start_tls", _spy_start_tls)

    event_id = uuid4()
    payload = {"id": str(event_id), "title": "TSMC N2"}

    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        network_backend=backend,
    ) as http_client:
        dispatcher = WebhookDispatcher(http_client=http_client, storage=rotated_storage)
        result = await dispatcher.dispatch(
            sub,
            event_id=event_id,
            event_type="NEW_STORY",
            payload=payload,
        )

    assert result.succeeded is True
    assert result.status_code == 200
    assert backend.connect_calls == [("93.184.216.34", 443)]
    assert captured_sni == ["hooks.example.com"]

    wire_raw = b"".join(backend.recorded_writes)
    head_bytes, body_bytes = wire_raw.split(b"\r\n\r\n", 1)
    head_lines = head_bytes.decode("latin1").split("\r\n")
    assert head_lines[0].startswith("POST /inofra ")
    headers = {
        k.strip().lower(): v.strip()
        for line in head_lines[1:]
        for k, _, v in [line.partition(":")]
    }
    assert headers["host"] == "hooks.example.com"
    assert headers["x-inofra-event-id"] == str(event_id)
    ts = headers["x-inofra-timestamp"]
    assert headers["x-inofra-signature"] == compute_hmac_signature(
        plaintext_secret, ts, body_bytes
    )
    assert json.loads(body_bytes) == payload


# ---------------------------------------------------------------------------
# 2. SSRF Protection on Private IPs & Redirects (Review Focus #1)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "ssrf_url",
    [
        "http://127.0.0.1:8080/hook",
        "http://169.254.169.254/latest/meta-data/",
        "http://100.64.0.1/internal",
        "http://[::ffff:127.0.0.1]/hook",
    ],
)
async def test_webhook_dispatcher_blocks_ssrf_targets_before_connecting(ssrf_url: str) -> None:
    from integrations.delivery.webhook import WebhookDispatcher

    storage = FakeStorageAdapter()
    sub = _make_subscription(storage, target_url=ssrf_url)
    await storage.create_webhook(sub)

    dialed = 0

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal dialed
        dialed += 1
        return httpx.Response(200)

    async with SSRFHttpClient(transport=httpx.MockTransport(_handler)) as http_client:
        dispatcher = WebhookDispatcher(
            http_client=http_client,
            storage=storage,
            base_backoff_sec=0.001,
        )
        result = await dispatcher.dispatch(
            sub,
            event_id=uuid4(),
            event_type="NEW_STORY",
            payload={"ok": True},
        )

    assert result.succeeded is False
    assert "ssrf" in result.error.lower()
    assert dialed == 0


async def test_webhook_dispatcher_blocks_302_redirect_to_metadata_ip() -> None:
    from integrations.delivery.webhook import WebhookDispatcher

    storage = FakeStorageAdapter()
    sub = _make_subscription(storage, target_url="https://redirector.example.com/hook")
    await storage.create_webhook(sub)

    dialed_urls: list[str] = []

    def _redirect_handler(request: httpx.Request) -> httpx.Response:
        dialed_urls.append(str(request.url))
        return httpx.Response(
            302,
            headers={"Location": "http://169.254.169.254/latest/meta-data/"},
        )

    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        transport=httpx.MockTransport(_redirect_handler),
    ) as http_client:
        dispatcher = WebhookDispatcher(
            http_client=http_client,
            storage=storage,
            base_backoff_sec=0.001,
        )
        result = await dispatcher.dispatch(
            sub,
            event_id=uuid4(),
            event_type="NEW_STORY",
            payload={"ok": True},
        )

    assert result.succeeded is False
    assert "ssrf" in result.error.lower()
    # Must never connect to 169.254.169.254 and must not retry SSRF policy blocks
    assert dialed_urls == ["https://redirector.example.com/hook"]


# ---------------------------------------------------------------------------
# 3. Retries, Exponential Backoff + Jitter & Circuit Breaker
# ---------------------------------------------------------------------------


async def test_webhook_dispatcher_retries_with_backoff_and_jitter_then_succeeds() -> None:
    from integrations.delivery.webhook import WebhookDispatcher

    storage = FakeStorageAdapter()
    sub = _make_subscription(storage, consecutive_failures=2)
    await storage.create_webhook(sub)

    attempts = 0
    recorded_sleeps: list[float] = []

    def _flaky_handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            return httpx.Response(503, text="unavailable")
        return httpx.Response(202, text="accepted")

    async def _fake_sleep(sec: float) -> None:
        recorded_sleeps.append(sec)

    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        transport=httpx.MockTransport(_flaky_handler),
    ) as http_client:
        dispatcher = WebhookDispatcher(
            http_client=http_client,
            storage=storage,
            max_retries=5,
            base_backoff_sec=0.1,
            max_backoff_sec=5.0,
            sleep_fn=_fake_sleep,
        )
        result = await dispatcher.dispatch(
            sub,
            event_id=uuid4(),
            event_type="NEW_STORY",
            payload={"hello": "world"},
        )

    assert result.succeeded is True
    assert result.status_code == 202
    assert attempts == 3
    assert len(recorded_sleeps) == 2
    assert all(s > 0 for s in recorded_sleeps)
    updated = await storage.get_webhook(sub.id)
    assert updated is not None
    assert updated.status == WebhookStatus.ACTIVE
    assert updated.consecutive_failures == 0
    assert updated.circuit_opened_at is None


async def test_webhook_dispatcher_exhausts_5_retries_and_opens_circuit_breaker() -> None:
    from integrations.delivery.webhook import WebhookDispatcher

    storage = FakeStorageAdapter()
    sub = _make_subscription(storage)
    await storage.create_webhook(sub)

    attempts = 0
    recorded_sleeps: list[float] = []

    def _always_500(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(500, text="server error")

    async def _fake_sleep(sec: float) -> None:
        recorded_sleeps.append(sec)

    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        transport=httpx.MockTransport(_always_500),
    ) as http_client:
        dispatcher = WebhookDispatcher(
            http_client=http_client,
            storage=storage,
            max_retries=5,
            base_backoff_sec=0.05,
            max_backoff_sec=2.0,
            circuit_failure_threshold=5,
            sleep_fn=_fake_sleep,
        )
        result = await dispatcher.dispatch(
            sub,
            event_id=uuid4(),
            event_type="NEW_STORY",
            payload={"hello": "world"},
        )

        assert result.succeeded is False
        assert result.status_code == 500
        # 1 initial attempt + 5 retries = 6 total attempts, 5 backoff sleeps
        assert attempts == 6
        assert len(recorded_sleeps) == 5
        assert all(s > 0 for s in recorded_sleeps)
        # Verify exponential growth (last sleep larger than first despite jitter)
        assert recorded_sleeps[-1] > recorded_sleeps[0]

        updated = await storage.get_webhook(sub.id)
        assert updated is not None
        assert updated.status == WebhookStatus.CIRCUIT_OPEN
        assert updated.consecutive_failures >= 5
        assert updated.circuit_opened_at is not None

        # Subsequent dispatch while CIRCUIT_OPEN must short-circuit without HTTP I/O
        blocked_result = await dispatcher.dispatch(
            updated,
            event_id=uuid4(),
            event_type="NEW_STORY",
            payload={"hello": "again"},
        )
        assert blocked_result.succeeded is False
        assert "circuit_open" in blocked_result.error.lower()
        assert attempts == 6


# ---------------------------------------------------------------------------
# 4. DeliveryWorker: Streams, XAUTOCLAIM Reaper, DLQ Routing & Replay
# ---------------------------------------------------------------------------


async def test_delivery_worker_consumes_match_events_and_scrape_triggers() -> None:
    from integrations.delivery.webhook import WebhookDispatcher
    from workers.delivery_worker import (
        DELIVERY_CONSUMER_GROUP,
        MATCH_EVENTS_STREAM,
        SCRAPE_TRIGGERS_STREAM,
        DeliveryWorker,
    )

    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()

    tenant_id = uuid4()
    topic_match = uuid4()
    topic_other = uuid4()

    sub_match = _make_subscription(
        storage,
        tenant_id=tenant_id,
        target_url="https://tenant.example.com/alerts",
        event_types=[StoryEventType.NEW_STORY],
        topic_ids=[topic_match],
    )
    sub_wrong_topic = _make_subscription(
        storage,
        tenant_id=tenant_id,
        target_url="https://tenant.example.com/other-topic",
        event_types=[StoryEventType.NEW_STORY],
        topic_ids=[topic_other],
    )
    sub_scrape = _make_subscription(
        storage,
        tenant_id=uuid4(),
        target_url="https://scraper.example.com/triggers",
    )
    await storage.create_webhook(sub_match)
    await storage.create_webhook(sub_wrong_topic)
    await storage.create_webhook(sub_scrape)

    delivered: list[tuple[str, dict[str, Any]]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        delivered.append((str(request.url), json.loads(request.content)))
        return httpx.Response(200, text="ok")

    match_event = _make_match_event(tenant_id=tenant_id, topic_id=topic_match)
    scrape_trigger = _make_scrape_trigger()

    await queue.publish(MATCH_EVENTS_STREAM, match_event.model_dump(mode="json"))
    await queue.publish(SCRAPE_TRIGGERS_STREAM, scrape_trigger.model_dump(mode="json"))

    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        transport=httpx.MockTransport(_handler),
    ) as http_client:
        dispatcher = WebhookDispatcher(http_client=http_client, storage=storage)
        worker = DeliveryWorker(
            queue=queue,
            storage=storage,
            dispatcher=dispatcher,
            scrape_trigger_webhooks=[sub_scrape],
        )
        processed = await worker.process_once()

    assert processed == 2
    assert len(delivered) == 2
    urls = {u for u, _ in delivered}
    assert urls == {
        "https://tenant.example.com/alerts",
        "https://scraper.example.com/triggers",
    }
    assert queue.pel[(MATCH_EVENTS_STREAM, DELIVERY_CONSUMER_GROUP)] == {}
    assert queue.pel[(SCRAPE_TRIGGERS_STREAM, DELIVERY_CONSUMER_GROUP)] == {}


async def test_delivery_worker_routes_exhausted_failures_to_dlq_and_replays() -> None:
    from integrations.delivery.webhook import WebhookDispatcher
    from workers.delivery_worker import (
        MATCH_EVENTS_STREAM,
        SCRAPE_TRIGGERS_STREAM,
        DeliveryWorker,
    )

    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()

    tenant_id = uuid4()
    topic_id = uuid4()
    sub = _make_subscription(
        storage,
        tenant_id=tenant_id,
        target_url="https://flaky.example.com/hook",
    )
    scrape_sub = _make_subscription(
        storage,
        tenant_id=uuid4(),
        target_url="https://flaky-scraper.example.com/hook",
    )
    await storage.create_webhook(sub)
    await storage.create_webhook(scrape_sub)

    should_fail = True
    delivered_urls: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        if should_fail:
            return httpx.Response(502, text="bad gateway")
        delivered_urls.append(str(request.url))
        return httpx.Response(200, text="ok")

    async def _noop_sleep(_sec: float) -> None:
        return None

    match_event = _make_match_event(tenant_id=tenant_id, topic_id=topic_id)
    scrape_trigger = _make_scrape_trigger()
    await queue.publish(MATCH_EVENTS_STREAM, match_event.model_dump(mode="json"))
    await queue.publish(SCRAPE_TRIGGERS_STREAM, scrape_trigger.model_dump(mode="json"))

    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        transport=httpx.MockTransport(_handler),
    ) as http_client:
        dispatcher = WebhookDispatcher(
            http_client=http_client,
            storage=storage,
            max_retries=5,
            base_backoff_sec=0.001,
            sleep_fn=_noop_sleep,
        )
        worker = DeliveryWorker(
            queue=queue,
            storage=storage,
            dispatcher=dispatcher,
            scrape_trigger_webhooks=[scrape_sub],
        )
        await worker.process_once()

        match_dlq = await queue.list_dlq(MATCH_EVENTS_STREAM)
        scrape_dlq = await queue.list_dlq(SCRAPE_TRIGGERS_STREAM)
        assert len(match_dlq) == 1
        assert len(scrape_dlq) == 1
        assert (await storage.get_webhook(sub.id)).status == WebhookStatus.CIRCUIT_OPEN  # type: ignore[union-attr]
        assert (await storage.get_webhook(scrape_sub.id)).status == WebhookStatus.CIRCUIT_OPEN  # type: ignore[union-attr]

        # Endpoint recovers & admin re-activates webhooks before replaying DLQ
        should_fail = False
        await storage.update_webhook_circuit(
            sub.id, status=WebhookStatus.ACTIVE, consecutive_failures=0, circuit_opened_at=None
        )
        await storage.update_webhook_circuit(
            scrape_sub.id,
            status=WebhookStatus.ACTIVE,
            consecutive_failures=0,
            circuit_opened_at=None,
        )

        replayed_match = await worker.replay_dlq(MATCH_EVENTS_STREAM)
        replayed_scrape = await worker.replay_dlq(SCRAPE_TRIGGERS_STREAM)
        assert replayed_match == 1
        assert replayed_scrape == 1
        assert await queue.list_dlq(MATCH_EVENTS_STREAM) == []
        assert await queue.list_dlq(SCRAPE_TRIGGERS_STREAM) == []

        processed = await worker.process_once()
        assert processed == 2
        assert set(delivered_urls) == {
            "https://flaky.example.com/hook",
            "https://flaky-scraper.example.com/hook",
        }


async def test_delivery_worker_xautoclaim_reaper_moves_poisoned_to_dlq() -> None:
    from integrations.delivery.webhook import WebhookDispatcher
    from workers.delivery_worker import (
        DELIVERY_CONSUMER_GROUP,
        MATCH_EVENTS_STREAM,
        DeliveryWorker,
    )

    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()

    tenant_id = uuid4()
    topic_id = uuid4()
    sub = _make_subscription(storage, tenant_id=tenant_id)
    await storage.create_webhook(sub)

    delivered_ids: list[str] = []

    def _ok_handler(request: httpx.Request) -> httpx.Response:
        delivered_ids.append(request.headers["x-inofra-event-id"])
        return httpx.Response(200, text="ok")

    recoverable_event = _make_match_event(tenant_id=tenant_id, topic_id=topic_id)
    poisoned_event = _make_match_event(tenant_id=tenant_id, topic_id=topic_id)

    m1_id = await queue.publish(MATCH_EVENTS_STREAM, recoverable_event.model_dump(mode="json"))
    m2_id = await queue.publish(MATCH_EVENTS_STREAM, poisoned_event.model_dump(mode="json"))

    # Simulate another crashed consumer having claimed both messages into PEL
    consumed = await queue.consume_group(
        MATCH_EVENTS_STREAM, DELIVERY_CONSUMER_GROUP, "crashed-worker", count=10
    )
    assert len(consumed) == 2

    stale_time = datetime.now(UTC) - timedelta(seconds=120)
    m1, _ = queue.pel[(MATCH_EVENTS_STREAM, DELIVERY_CONSUMER_GROUP)][m1_id]
    m2, _ = queue.pel[(MATCH_EVENTS_STREAM, DELIVERY_CONSUMER_GROUP)][m2_id]
    # m1 becomes delivery_count=2 (<=5 -> reprocessed), m2 becomes 6 (>5 -> DLQ)
    queue.pel[(MATCH_EVENTS_STREAM, DELIVERY_CONSUMER_GROUP)][m1_id] = (
        m1.model_copy(update={"delivery_count": 1}),
        stale_time,
    )
    queue.pel[(MATCH_EVENTS_STREAM, DELIVERY_CONSUMER_GROUP)][m2_id] = (
        m2.model_copy(update={"delivery_count": 5}),
        stale_time,
    )

    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        transport=httpx.MockTransport(_ok_handler),
    ) as http_client:
        dispatcher = WebhookDispatcher(http_client=http_client, storage=storage)
        worker = DeliveryWorker(
            queue=queue,
            storage=storage,
            dispatcher=dispatcher,
            visibility_timeout_ms=60_000,
            max_stream_retries=5,
        )
        reclaimed_count = await worker.reap_stalled_once()

    assert reclaimed_count == 2
    assert delivered_ids == [str(recoverable_event.id)]
    dlq_items = await queue.list_dlq(MATCH_EVENTS_STREAM)
    assert len(dlq_items) == 1
    assert dlq_items[0].payload["original_message"]["payload"]["id"] == str(poisoned_event.id)
    assert queue.pel[(MATCH_EVENTS_STREAM, DELIVERY_CONSUMER_GROUP)] == {}


async def test_delivery_worker_acks_unconfigured_scrape_triggers_and_dlqs_malformed_payloads() -> (
    None
):
    from integrations.delivery.webhook import WebhookDispatcher
    from workers.delivery_worker import (
        DELIVERY_CONSUMER_GROUP,
        MATCH_EVENTS_STREAM,
        SCRAPE_TRIGGERS_STREAM,
        DeliveryWorker,
    )

    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()

    scrape_trigger = _make_scrape_trigger()
    await queue.publish(SCRAPE_TRIGGERS_STREAM, scrape_trigger.model_dump(mode="json"))
    await queue.publish(MATCH_EVENTS_STREAM, {"malformed": True})

    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        transport=httpx.MockTransport(lambda req: httpx.Response(200)),
    ) as http_client:
        dispatcher = WebhookDispatcher(http_client=http_client, storage=storage)
        worker = DeliveryWorker(
            queue=queue,
            storage=storage,
            dispatcher=dispatcher,
            scrape_trigger_webhooks=None,
            block_ms=0,
            reaper_interval_sec=0.02,
        )
        stop = asyncio.Event()

        async def _stop_soon() -> None:
            await asyncio.sleep(0.05)
            stop.set()

        await asyncio.gather(worker.run_forever(stop), _stop_soon())

    assert queue.pel[(SCRAPE_TRIGGERS_STREAM, DELIVERY_CONSUMER_GROUP)] == {}
    assert queue.pel[(MATCH_EVENTS_STREAM, DELIVERY_CONSUMER_GROUP)] == {}
    assert await queue.list_dlq(SCRAPE_TRIGGERS_STREAM) == []
    bad_dlq = await queue.list_dlq(MATCH_EVENTS_STREAM)
    assert len(bad_dlq) == 1
    assert "invalid_match_event_payload" in bad_dlq[0].payload["error"]

