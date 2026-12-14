"""A property-maintenance worker with a small, rate-limited consume loop."""

from __future__ import annotations

import json
import os
import time
from dataclasses import asdict, dataclass
from types import SimpleNamespace
from typing import Any, Callable

import requests


class InfraiError(RuntimeError):
    def __init__(self, code: str, detail: Any, status: int) -> None:
        super().__init__(f"{code}: {detail}")
        self.code = code
        self.status = status
        self.detail = detail


class _Client:
    def __init__(self, key: str, session: requests.Session | None = None) -> None:
        self.key = key
        self.session = session or requests.Session()

    def request(self, method: str, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        for attempt in range(4):
            response = self.session.request(
                method=method,
                url=f"https://api.infrai.cc{path}",
                json=payload,
                headers={"Authorization": f"Bearer {self.key}"},
                timeout=30,
            )
            envelope = response.json()
            if response.status_code == 429 and attempt < 3:
                retry_after = response.headers.get("Retry-After")
                delay = float(retry_after) if retry_after else 2**attempt
                time.sleep(delay)
                continue
            if not envelope.get("ok"):
                error = envelope.get("error") or {}
                raise InfraiError(error.get("code", "REQUEST_REJECTED"), error, response.status_code)
            return envelope.get("data") or {}
        raise RuntimeError("request retry budget exhausted")

    def consume(self, queue: str, max_messages: int, visibility_timeout: int) -> dict[str, Any]:
        return self.request("POST", "/v1/queue/consume", {
            "queue": queue,
            "max_messages": max_messages,
            "visibility_timeout": visibility_timeout,
        })

    def ack(self, queue: str, message_id: str) -> dict[str, Any]:
        return self.request("POST", "/v1/queue/ack", {"queue": queue, "message_id": message_id})


def _client() -> _Client:
    return _Client(os.environ["INFRAI_API_KEY"])


@dataclass(frozen=True)
class MaintenanceRequest:
    request_id: str
    property_id: str
    unit: str
    issue: str


@dataclass(frozen=True)
class TenantDocument:
    document_id: str
    tenant_id: str
    document_type: str


@dataclass(frozen=True)
class InspectionReminder:
    reminder_id: str
    property_id: str
    due_on: str


Job = MaintenanceRequest | TenantDocument | InspectionReminder


def should_process(job: Job, now_epoch: float, next_allowed_epoch: float) -> bool:
    """Make the business decision before touching a message."""
    return now_epoch >= next_allowed_epoch and bool(asdict(job))


def encode_job(job: Job) -> dict[str, Any]:
    kind = type(job).__name__
    return {"job_id": asdict(job).get("request_id") or asdict(job).get("document_id") or asdict(job).get("reminder_id"), "kind": kind, "data": asdict(job)}


def process_once(
    queue: str,
    interval_seconds: float,
    now: Callable[[], float] = time.monotonic,
    client: _Client | None = None,
) -> list[str]:
    api = client or _client()
    batch = api.consume(queue, max_messages=1, visibility_timeout=60)
    messages = batch.get("messages") or []
    if not messages:
        return []
    accepted: list[str] = []
    next_allowed = 0.0
    for message in messages:
        job = decode_job(message["payload"])
        current = now()
        if should_process(job, current, next_allowed):
            accepted.append(message["message_id"])
            api.ack(queue, message["message_id"])
            next_allowed = current + interval_seconds
    return accepted


def decode_job(payload: str | dict[str, Any]) -> Job:
    value = json.loads(payload) if isinstance(payload, str) else payload
    data = value["data"]
    kind = value["kind"]
    models: dict[str, type[Job]] = {
        "MaintenanceRequest": MaintenanceRequest,
        "TenantDocument": TenantDocument,
        "InspectionReminder": InspectionReminder,
    }
    return models[kind](**data)


# The call-site shape is infrai.queue.consume(...); the service keeps the client injectable for tests.
infrai = SimpleNamespace(queue=SimpleNamespace(consume=_Client.consume, ack=_Client.ack))


if __name__ == "__main__":
    print(process_once("property-jobs", interval_seconds=0.25))
