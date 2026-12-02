#!/usr/bin/env python3
"""Smoke-check a running stack (docker compose up, or local uvicorn).

Usage:
    python3 scripts/smoke.py [BASE_URL]

Runs four scenarios through the JSON API and asserts the expected summaries:

1. healthy batch      -> all compatible, 1 request
2. legacy batch       -> old policies pinpointed, compatible peers cleared
3. reorder fault demo -> invalid response, everything unverified
4. slow-chunks demo   -> segmented body outlasts the total timeout: the slow
                         group stays unverified and is not split, while the
                         other group keeps the remaining budget
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
TARGET = "backup.example.com/v2"


def load(name: str) -> list[dict]:
    return json.loads((ROOT / "samples" / name).read_text(encoding="utf-8"))


def call(base_url: str, objects: list[dict], budget: int) -> dict:
    response = httpx.post(
        f"{base_url.rstrip('/')}/api/convert-check",
        json={
            "objects": objects,
            "target_api_version": TARGET,
            "max_requests": budget,
        },
        timeout=60,
    )
    response.raise_for_status()
    return response.json()


def main() -> int:
    base_url = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
    failures = 0

    healthy = call(base_url, load("healthy-batch.json"), 4)
    print("healthy:", healthy["requests_used"], healthy["summary"])
    if healthy["summary"] != {"compatible": 2, "incompatible": 0, "unverified": 0}:
        print("  FAIL: expected 2 compatible objects")
        failures += 1
    if healthy["requests_used"] != 1:
        print("  FAIL: healthy batch should take exactly 1 request")
        failures += 1

    legacy = call(base_url, load("backup-policies.json"), 20)
    print("legacy:", legacy["requests_used"], legacy["summary"])
    by_name = {o["name"]: o for o in legacy["objects"]}
    if by_name["weekly-archive"]["status"] != "incompatible":
        print("  FAIL: weekly-archive should be incompatible")
        failures += 1
    if by_name["legacy-fileserver"]["status"] != "incompatible":
        print("  FAIL: legacy-fileserver should be incompatible")
        failures += 1
    if legacy["summary"]["unverified"] != 0:
        print("  FAIL: generous budget should leave nothing unverified")
        failures += 1

    reorder = call(base_url, load("reorder-demo.json"), 4)
    print("reorder:", reorder["requests_used"], reorder["summary"])
    if reorder["batch_outcome"] != "invalid":
        print("  FAIL: reordered response must be treated as invalid")
        failures += 1
    if reorder["summary"]["unverified"] != 2:
        print("  FAIL: invalid response must leave both objects unverified")
        failures += 1

    slow_started = time.monotonic()
    slow = call(base_url, load("slow-chunks-demo.json"), 20)
    slow_elapsed = time.monotonic() - slow_started
    print("slow-chunks:", slow["requests_used"], slow["summary"], f"({slow_elapsed:.1f}s)")
    slow_by_name = {o["name"]: o for o in slow["objects"]}
    if slow_by_name["slow-streaming-db"]["status"] != "unverified":
        print("  FAIL: segmented slow reply must leave the slow group unverified")
        failures += 1
    if "超时" not in slow_by_name["slow-streaming-db"]["reason"]:
        print("  FAIL: slow group reason must report a timeout")
        failures += 1
    if slow_by_name["weekly-archive"]["status"] != "incompatible":
        print("  FAIL: other groups must keep using the remaining budget")
        failures += 1
    if slow_by_name["ci-cache"]["status"] != "compatible":
        print("  FAIL: healthy objects in the other branch must be cleared")
        failures += 1
    timeout_requests = [r for r in slow["requests"] if r["outcome"] == "error"]
    if len(timeout_requests) != 1 or timeout_requests[0]["object_indexes"] != [1, 2]:
        print("  FAIL: exactly the slow subgroup must record one timed-out request")
        failures += 1
    # The slow group must not be split: no single-object requests for #1/#2.
    if any(len(r["object_indexes"]) == 1 and r["object_indexes"][0] in (1, 2)
           for r in slow["requests"]):
        print("  FAIL: timed-out group must not be split further")
        failures += 1

    if failures:
        print(f"{failures} check(s) failed")
        return 1
    print("all smoke checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
