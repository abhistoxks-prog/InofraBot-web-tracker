"""Inbound L1 webhook push & WebSub verification/ingest routes (/v1/ingest/*)."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
from calendar import timegm
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any
from urllib.parse import urljoin, urlsplit
from uuid import UUID, uuid4

import feedparser
from fastapi import APIRouter, HTTPException, Query, Request, status
from fastapi.responses import PlainTextResponse

from api.deps import RAW_SIGHTINGS_STREAM, QueueDep, StorageDep, enforce_rate_limit
from core.models.domain import DetectionLayer, InofraModel, PeekStatus, Source
from core.models.events import RawSighting
from core.normalization.url import canonicalize_url

router = APIRouter(prefix="/v1/ingest", tags=["ingest"])

MAX_INGEST_BODY_BYTES = 1_048_576  # 1 MB


class WebhookIngestResponse(InofraModel):
    accepted: int
    sighting_id: UUID


class WebSubIngestResponse(InofraModel):
    accepted: int
    sighting_ids: list[UUID]


async def _read_body_with_cap(request: Request, max_bytes: int = MAX_INGEST_BODY_BYTES) -> bytes:
    raw_cl = request.headers.get("Content-Length")
    if raw_cl is not None:
        try:
            if int(raw_cl) > max_bytes:
                raise HTTPException(
                    status_code=status.HTTP_413_CONTENT_TOO_LARGE,
                    detail="Ingest payload exceeds 1 MB limit",
                )
        except ValueError:
            pass

    buf = bytearray()
    async for chunk in request.stream():
        buf.extend(chunk)
        if len(buf) > max_bytes:
            raise HTTPException(
                status_code=status.HTTP_413_CONTENT_TOO_LARGE,
                detail="Ingest payload exceeds 1 MB limit",
            )
    return bytes(buf)


def _verify_hmac_header(header_value: str | None, secret: str, raw_body: bytes) -> bool:
    if not header_value:
        return False
    cleaned = header_value.strip()
    if not cleaned:
        return False

    lowered = cleaned.lower()
    if lowered.startswith("sha256="):
        algo = hashlib.sha256
        provided = lowered[7:].strip()
    elif lowered.startswith("sha1="):
        algo = hashlib.sha1
        provided = lowered[5:].strip()
    elif "=" not in lowered:
        algo = hashlib.sha256
        provided = lowered
    else:
        return False

    if not provided:
        return False
    expected = hmac.new(secret.encode(), raw_body, algo).hexdigest()
    return hmac.compare_digest(provided, expected)


def _parse_iso_datetime(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, str):
        cleaned = value.strip()
        if not cleaned:
            return None
        if cleaned.endswith("Z"):
            cleaned = f"{cleaned[:-1]}+00:00"
        try:
            dt = datetime.fromisoformat(cleaned)
        except ValueError:
            return None
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    return None


def _build_sighting_from_item_dict(
    source: Source, item: dict[str, Any], *, now: datetime
) -> RawSighting:
    raw_url_val = item.get("url") or item.get("canonical_url") or item.get("link")
    raw_url = (
        urljoin(source.canonical_base_url, str(raw_url_val).strip())
        if isinstance(raw_url_val, str) and raw_url_val.strip()
        else source.canonical_base_url
    )
    try:
        canon_url = canonicalize_url(raw_url)
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"Invalid item URL: {exc}",
        ) from exc
    if urlsplit(canon_url).scheme.lower() not in {"http", "https"}:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Item URL must use http or https scheme",
        )

    title = str(item.get("title") or "").strip()
    if not title:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Item title must be non-empty",
        )
    snippet = str(
        item.get("snippet") or item.get("summary") or item.get("description") or ""
    ).strip()
    published_at = _parse_iso_datetime(item.get("published_at"))
    content_hash = hashlib.sha256(f"{canon_url}|{title}|{snippet[:200]}".encode()).hexdigest()

    return RawSighting(
        sighting_id=uuid4(),
        source_id=source.id,
        domain_id=source.domain_id,
        section_id=source.section_id,
        tracking_mode=source.tracking_mode,
        canonical_url=canon_url,
        raw_url=raw_url,
        title=title,
        snippet=snippet[:2000],
        content_hash=content_hash,
        peek_status=PeekStatus.NOT_NEEDED,
        published_at=published_at,
        sighted_at=now,
    )


def _parse_websub_xml_sync(raw_body: bytes, source: Source, now: datetime) -> list[RawSighting]:
    parsed = feedparser.parse(raw_body)
    entries = list(getattr(parsed, "entries", []) or [])
    sightings: list[RawSighting] = []
    for entry in entries[:50]:
        raw_link = str(entry.get("link") or entry.get("id") or source.canonical_base_url).strip()
        resolved = urljoin(source.canonical_base_url, raw_link)
        try:
            canon = canonicalize_url(resolved)
        except ValueError:
            continue
        if urlsplit(canon).scheme.lower() not in {"http", "https"}:
            continue
        title = str(entry.get("title") or canon).strip()
        snippet = str(entry.get("summary") or entry.get("description") or "").strip()[:2000]
        pub_dt: datetime | None = None
        if entry.get("published_parsed"):
            pub_dt = datetime.fromtimestamp(timegm(entry["published_parsed"]), tz=UTC)
        elif entry.get("updated_parsed"):
            pub_dt = datetime.fromtimestamp(timegm(entry["updated_parsed"]), tz=UTC)
        content_hash = hashlib.sha256(f"{canon}|{title}|{snippet[:200]}".encode()).hexdigest()
        sightings.append(
            RawSighting(
                sighting_id=uuid4(),
                source_id=source.id,
                domain_id=source.domain_id,
                section_id=source.section_id,
                tracking_mode=source.tracking_mode,
                canonical_url=canon,
                raw_url=resolved,
                title=title,
                snippet=snippet,
                content_hash=content_hash,
                peek_status=PeekStatus.NOT_NEEDED,
                published_at=pub_dt,
                sighted_at=now,
            )
        )
    return sightings


@router.post(
    "/webhook/{source_id}",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=WebhookIngestResponse,
)
async def ingest_webhook(
    source_id: UUID,
    request: Request,
    storage: StorageDep,
    queue: QueueDep,
) -> WebhookIngestResponse:
    await enforce_rate_limit(
        queue, bucket="ingest_webhook", tenant_id=source_id, limit=120, window_sec=60
    )
    raw_body = await _read_body_with_cap(request)

    source = await storage.get_source(source_id)
    if (
        source is None
        or source.active_method != DetectionLayer.L1_WEBHOOK
        or not source.ingest_secret_encrypted
    ):
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Webhook source not found"
        )

    secret = storage.decrypt_secret(source.ingest_secret_encrypted)
    sig_header = request.headers.get("X-Inofra-Signature")
    if not _verify_hmac_header(sig_header, secret, raw_body):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing X-Inofra-Signature",
        )

    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Webhook payload must be valid UTF-8 JSON",
        ) from exc

    if not isinstance(payload, dict):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Webhook JSON payload must be an object",
        )

    sighting = _build_sighting_from_item_dict(source, payload, now=datetime.now(UTC))
    await queue.publish(RAW_SIGHTINGS_STREAM, sighting.model_dump(mode="json"))
    return WebhookIngestResponse(accepted=1, sighting_id=sighting.sighting_id)


@router.get("/websub/{source_id}", response_class=PlainTextResponse)
async def verify_websub_subscription(
    source_id: UUID,
    hub_mode: Annotated[str, Query(alias="hub.mode")],
    hub_topic: Annotated[str, Query(alias="hub.topic")],
    hub_challenge: Annotated[str, Query(alias="hub.challenge")],
    hub_verify_token: Annotated[str, Query(alias="hub.verify_token")],
    storage: StorageDep,
    hub_lease_seconds: Annotated[int | None, Query(alias="hub.lease_seconds")] = None,
) -> PlainTextResponse:
    source = await storage.get_source(source_id)
    if source is None or source.active_method != DetectionLayer.L1_WEBSUB:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="WebSub source not found")

    if hub_mode not in {"subscribe", "unsubscribe"}:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN, detail="Unsupported hub.mode"
        )

    token_hash = hashlib.sha256(hub_verify_token.encode()).hexdigest()
    intent = await storage.verify_and_consume_websub_intent(source_id, token_hash)
    if intent is None:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Invalid, expired, or already verified WebSub token",
        )

    try:
        topic_matches = canonicalize_url(hub_topic) == canonicalize_url(intent.topic_url)
    except ValueError:
        topic_matches = hub_topic == intent.topic_url
    if not topic_matches:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="WebSub hub.topic mismatch",
        )

    lease_sec = (
        hub_lease_seconds
        if hub_lease_seconds is not None and hub_lease_seconds > 0
        else intent.lease_seconds
    )
    now = datetime.now(UTC)
    await storage.update_source(
        source.model_copy(
            update={"websub_lease_expires_at": now + timedelta(seconds=lease_sec)}
        )
    )
    return PlainTextResponse(content=hub_challenge, status_code=status.HTTP_200_OK)


@router.post(
    "/websub/{source_id}",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=WebSubIngestResponse,
)
async def ingest_websub(
    source_id: UUID,
    request: Request,
    storage: StorageDep,
    queue: QueueDep,
) -> WebSubIngestResponse:
    await enforce_rate_limit(
        queue, bucket="ingest_websub", tenant_id=source_id, limit=120, window_sec=60
    )
    raw_body = await _read_body_with_cap(request)

    source = await storage.get_source(source_id)
    if source is None or source.active_method != DetectionLayer.L1_WEBSUB:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="WebSub source not found")

    # Fail closed: WebSub push notifications must be authenticated with an HMAC secret.
    if not source.ingest_secret_encrypted:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="WebSub source is missing HMAC signing secret",
        )

    secret = storage.decrypt_secret(source.ingest_secret_encrypted)
    sig_header = request.headers.get("X-Hub-Signature-256") or request.headers.get(
        "X-Hub-Signature"
    )
    if not _verify_hmac_header(sig_header, secret, raw_body):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing X-Hub-Signature",
        )

    now = datetime.now(UTC)
    content_type = request.headers.get("Content-Type", "").lower()
    sightings: list[RawSighting] = []

    if "json" in content_type or raw_body.lstrip().startswith((b"{", b"[")):
        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="Malformed JSON WebSub payload",
            ) from exc
        if isinstance(payload, dict) and isinstance(payload.get("items"), list):
            for entry in payload["items"][:50]:
                if isinstance(entry, dict):
                    sightings.append(_build_sighting_from_item_dict(source, entry, now=now))
        elif isinstance(payload, dict):
            sightings.append(_build_sighting_from_item_dict(source, payload, now=now))
        else:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="Unsupported JSON WebSub payload shape",
            )
    else:
        sightings = await asyncio.to_thread(_parse_websub_xml_sync, raw_body, source, now)

    for sighting in sightings:
        await queue.publish(RAW_SIGHTINGS_STREAM, sighting.model_dump(mode="json"))

    return WebSubIngestResponse(
        accepted=len(sightings),
        sighting_ids=[s.sighting_id for s in sightings],
    )
