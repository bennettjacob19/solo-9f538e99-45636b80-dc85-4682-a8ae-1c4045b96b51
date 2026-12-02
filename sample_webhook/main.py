"""Local sample webhook for demonstrating CRD conversion checks.

It implements enough of the apiextensions.k8s.io/v1 ConversionReview contract to
exercise the pre-check page:

* BackupPolicy objects in ``backup.example.com/v1alpha1`` are converted to
  ``backup.example.com/v2``.
* Objects that still use removed fields (``spec.retention.legacyDays`` or
  ``spec.storage.legacyVolume``) are rejected as a whole request with a Failure
  result — they must be migrated before upgrading.
* Demo fault annotations under ``demo.platform.local/fault`` can force a
  mis-ordered response (``reorder``), a UID mismatch (``wrong-uid``), a truncated
  result (``bad-count``), a slow response (``slow``), or a **segmented slow
  response** (``slow-chunks``): the body is streamed in many small chunks with
  short pauses, so each inter-chunk gap stays below the client timeout but the
  full body takes longer than ``WEBHOOK_TIMEOUT_SECONDS`` to arrive.

The service intentionally echoes the request UID for every request; the pre-check
validates that echo before trusting any result.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from typing import Any, AsyncIterator

from fastapi import Body, FastAPI
from fastapi.responses import JSONResponse, StreamingResponse

API_GROUP = "backup.example.com"
SOURCE_VERSION = "v1alpha1"
TARGET_VERSION = "v2"
TARGET_API_VERSION = f"{API_GROUP}/{TARGET_VERSION}"
FAULT_ANNOTATION = "demo.platform.local/fault"
SLOW_SECONDS = float(os.environ.get("WEBHOOK_SLOW_SECONDS", "30"))
# Total time a ``slow-chunks`` reply takes to finish streaming. Defaults are
# chosen so the body outlasts the pre-check's WEBHOOK_TIMEOUT_SECONDS (10s in
# docker-compose.yml) while every inter-chunk gap stays well below it.
SLOW_CHUNKS_SECONDS = float(os.environ.get("WEBHOOK_SLOW_CHUNKS_SECONDS", "12"))
SLOW_CHUNK_INTERVAL = float(os.environ.get("WEBHOOK_SLOW_CHUNK_INTERVAL", "0.8"))
SLOW_CHUNK_SIZE = int(os.environ.get("WEBHOOK_SLOW_CHUNK_SIZE", "64"))

app = FastAPI(title="Sample CRD conversion webhook")


def _annotations(obj: dict[str, Any]) -> dict[str, Any]:
    meta = obj.get("metadata")
    if not isinstance(meta, dict):
        return {}
    annotations = meta.get("annotations")
    return annotations if isinstance(annotations, dict) else {}


def _request_faults(document: Any) -> set[str]:
    """Collect the demo fault annotations carried by a ConversionReview request."""
    request = document.get("request") if isinstance(document, dict) else None
    objects = request.get("objects") if isinstance(request, dict) else None
    if not isinstance(objects, list):
        return set()
    faults: set[str] = set()
    for obj in objects:
        if isinstance(obj, dict):
            fault = _annotations(obj).get(FAULT_ANNOTATION)
            if fault:
                faults.add(fault)
    return faults


async def _chunked_body(payload: bytes) -> AsyncIterator[bytes]:
    """Yield ``payload`` in small chunks with short, even pauses between them.

    The chunks are tiny and the pauses short, so no single read on the client
    side stalls for long; the body as a whole nevertheless takes
    ``WEBHOOK_SLOW_CHUNKS_SECONDS`` to arrive — past the pre-check's total
    deadline when the defaults are used.
    """
    chunk_size = SLOW_CHUNK_SIZE
    pieces = [payload[i : i + chunk_size] for i in range(0, len(payload), chunk_size)]
    if len(pieces) < 2:
        yield payload
        return
    gap = min(
        SLOW_CHUNK_INTERVAL,
        SLOW_CHUNKS_SECONDS / (len(pieces) - 1),
    )
    for index, piece in enumerate(pieces):
        if index:
            await asyncio.sleep(gap)
        yield piece


def _failure(uid: str, message: str) -> dict[str, Any]:
    return {
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "ConversionReview",
        "response": {
            "uid": uid,
            "result": {"status": "Failure", "message": message},
        },
    }


def _blocking_field(spec: dict[str, Any]) -> str | None:
    retention = spec.get("retention")
    if isinstance(retention, dict) and "legacyDays" in retention:
        return "spec.retention.legacyDays"
    storage = spec.get("storage")
    if isinstance(storage, dict) and "legacyVolume" in storage:
        return "spec.storage.legacyVolume"
    if "legacyBackupPath" in spec:
        return "spec.legacyBackupPath"
    return None


def _convert_object(obj: dict[str, Any]) -> dict[str, Any]:
    spec = obj.get("spec")
    spec = dict(spec) if isinstance(spec, dict) else {}

    schedule = spec.get("schedule")
    if isinstance(schedule, dict):
        cron = schedule.get("cron", "")
    elif isinstance(schedule, str):
        cron = schedule
    else:
        cron = ""

    retention = spec.get("retention")
    if isinstance(retention, dict):
        retention_days = retention.get("days", 0)
    else:
        retention_days = spec.get("retentionDays", 0)

    target = spec.get("target")
    if isinstance(target, dict) and "pvc" in target:
        target = {"persistentVolumeClaim": target["pvc"]}

    converted_spec = {
        "schedule": {"cron": cron},
        "retentionDays": retention_days,
        "target": target,
    }
    # Carry through any other non-legacy spec keys untouched.
    for key, value in spec.items():
        if key not in {"schedule", "retention", "retentionDays", "target", "storage"}:
            converted_spec[key] = value

    return {
        "apiVersion": TARGET_API_VERSION,
        "kind": obj.get("kind"),
        "metadata": obj.get("metadata", {}),
        "spec": converted_spec,
    }


def handle_review(document: Any) -> JSONResponse:
    if not isinstance(document, dict):
        return JSONResponse({"error": "body must be a JSON object"}, status_code=400)
    if document.get("apiVersion") != "apiextensions.k8s.io/v1":
        return JSONResponse({"error": "unsupported ConversionReview apiVersion"}, status_code=400)
    if document.get("kind") != "ConversionReview":
        return JSONResponse({"error": "kind must be ConversionReview"}, status_code=400)
    request = document.get("request")
    if not isinstance(request, dict):
        return JSONResponse({"error": "missing request"}, status_code=400)
    uid = request.get("uid")
    if not isinstance(uid, str) or not uid:
        return JSONResponse({"error": "request.uid is required"}, status_code=400)
    desired = request.get("desiredAPIVersion")
    objects = request.get("objects")
    if not isinstance(objects, list) or not objects:
        return JSONResponse({"error": "request.objects must be a non-empty array"}, status_code=400)

    faults = _request_faults(document)
    if "slow" in faults:
        time.sleep(SLOW_SECONDS)

    if desired != TARGET_API_VERSION:
        return JSONResponse(
            _failure(uid, f"本 webhook 只支持转换到 {TARGET_API_VERSION}，收到 {desired!r}")
        )

    converted: list[dict[str, Any]] = []
    for obj in objects:
        if not isinstance(obj, dict) or obj.get("kind") != "BackupPolicy":
            return JSONResponse(_failure(uid, "只支持 BackupPolicy 资源"))
        api_version = obj.get("apiVersion")
        if api_version not in (TARGET_API_VERSION, f"{API_GROUP}/{SOURCE_VERSION}"):
            return JSONResponse(_failure(uid, f"不支持源版本 {api_version!r}"))
        spec = obj.get("spec")
        spec = spec if isinstance(spec, dict) else {}
        blocker = _blocking_field(spec)
        if blocker:
            namespace = (obj.get("metadata") or {}).get("namespace") or "-"
            name = (obj.get("metadata") or {}).get("name") or "?"
            return JSONResponse(
                _failure(
                    uid,
                    f"旧策略 {namespace}/{name} 仍使用已移除字段 {blocker}，"
                    "无法自动转换，请先迁移",
                )
            )
        if api_version == TARGET_API_VERSION:
            converted.append(obj)
        else:
            converted.append(_convert_object(obj))

    if "reorder" in faults and len(converted) >= 2:
        converted = converted[:-2] + [converted[-1], converted[-2]]
    if "bad-count" in faults and len(converted) > 1:
        converted = converted[:-1]

    response_uid = "00000000-0000-0000-0000-000000000000" if "wrong-uid" in faults else uid
    review = {
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "ConversionReview",
        "response": {
            "uid": response_uid,
            "convertedObjects": converted,
            "result": {
                "status": "Success",
                "message": f"converted {len(converted)} object(s) to {TARGET_API_VERSION}",
            },
        },
    }
    return JSONResponse(review)


@app.post("/convert")
async def convert(document: Any = Body(default=None)):
    response = handle_review(document)
    # Only a successful ConversionReview is streamed: explicit Failure replies
    # (e.g. a rejected batch) still come back immediately so the pre-check can
    # proceed to split the group and hit the slow subgroup on its own request.
    faults = _request_faults(document)
    if "slow-chunks" in faults and response.status_code == 200:
        body = response.body
        return StreamingResponse(
            _chunked_body(body),
            status_code=response.status_code,
            media_type="application/json",
        )
    return response


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}
