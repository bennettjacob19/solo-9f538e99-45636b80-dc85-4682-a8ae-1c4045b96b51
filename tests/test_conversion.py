"""Unit tests for the ConversionReview probing engine."""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.conversion import (  # noqa: E402
    InvalidResponse,
    InputError,
    build_conversion_review,
    inspect_conversion_review,
    parse_batch,
    run_probe,
    validate_budget,
    validate_target_api_version,
)

TARGET = "backup.example.com/v2"


def make_object(name: str, *, namespace: str = "prod", legacy: bool = False) -> dict:
    spec = {
        "schedule": {"cron": "0 2 * * *"},
        "retention": {"days": 14},
        "target": {"pvc": "backup-store"},
    }
    if legacy:
        spec["retention"]["legacyDays"] = 14
    return {
        "apiVersion": "backup.example.com/v1alpha1",
        "kind": "BackupPolicy",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "uid": f"uid-{namespace}-{name}",
        },
        "spec": spec,
    }


def convert(obj: dict) -> dict:
    spec = obj["spec"]
    return {
        "apiVersion": TARGET,
        "kind": obj["kind"],
        "metadata": obj["metadata"],
        "spec": {
            "schedule": spec["schedule"],
            "retentionDays": spec["retention"]["days"],
            "target": spec["target"],
        },
    }


class FakeWebhook:
    """Deterministic webhook used by the engine tests.

    ``legacy`` names are rejected whenever they appear in a request.
    """

    def __init__(self, legacy: set[str] | None = None, mode: str = "normal") -> None:
        self.legacy = legacy or set()
        self.mode = mode
        self.calls: list[list[str]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        document = json.loads(request.content)
        review = document["request"]
        names = [o["metadata"]["name"] for o in review["objects"]]
        self.calls.append(names)
        uid = review["uid"]

        if self.mode == "timeout":
            raise httpx.ReadTimeout("simulated timeout", request=request)
        if self.mode == "http500":
            return httpx.Response(500, json={"error": "boom"})
        if self.mode == "not-json":
            return httpx.Response(200, content=b"<html>oops</html>")
        if self.mode == "wrong-uid":
            uid = "not-the-sent-uid"

        blocking = [n for n in names if n in self.legacy]
        if blocking:
            return httpx.Response(
                200,
                json={
                    "apiVersion": "apiextensions.k8s.io/v1",
                    "kind": "ConversionReview",
                    "response": {
                        "uid": uid,
                        "result": {
                            "status": "Failure",
                            "message": f"cannot convert {', '.join(blocking)}",
                        },
                    },
                },
            )

        converted = [convert(o) for o in review["objects"]]
        if self.mode == "reorder" and len(converted) > 1:
            converted = converted[1:] + converted[:1]
        return httpx.Response(
            200,
            json={
                "apiVersion": "apiextensions.k8s.io/v1",
                "kind": "ConversionReview",
                "response": {
                    "uid": uid,
                    "convertedObjects": converted,
                    "result": {"status": "Success"},
                },
            },
        )


def probe(webhook, objects, budget=20, timeout=1.0):
    candidates = parse_batch(json.dumps(objects))
    transport = httpx.MockTransport(webhook)
    return run_probe(
        candidates,
        webhook_url="http://webhook.test/convert",
        target_api_version=TARGET,
        max_requests=budget,
        timeout_seconds=timeout,
        transport=transport,
    )


class ChunkedWebhook:
    """Webhook that streams replies in small chunks with short pauses.

    ``slow`` names are served as a segmented success body: every inter-chunk
    gap is below the client timeout, but the whole body takes longer than the
    total deadline to arrive. Rejected groups (containing a ``legacy`` name)
    reply immediately, mirroring the sample webhook behaviour.
    """

    def __init__(
        self,
        slow: set[str] | None = None,
        legacy: set[str] | None = None,
        *,
        chunk_interval: float = 0.05,
        chunk_size: int = 32,
    ) -> None:
        self.slow = slow or set()
        self.legacy = legacy or set()
        self.chunk_interval = chunk_interval
        self.chunk_size = chunk_size
        self.calls: list[list[str]] = []
        self.timings: list[tuple[float, float]] = []

    def _segments(self, payload: bytes):
        def generator():
            for index, i in enumerate(range(0, len(payload), self.chunk_size)):
                if index:
                    time.sleep(self.chunk_interval)
                yield payload[i : i + self.chunk_size]

        return generator()

    def __call__(self, request: httpx.Request) -> httpx.Response:
        document = json.loads(request.content)
        review = document["request"]
        names = [o["metadata"]["name"] for o in review["objects"]]
        self.calls.append(names)
        self.timings.append((time.monotonic(), time.monotonic()))
        uid = review["uid"]

        blocking = [n for n in names if n in self.legacy]
        if blocking:
            return httpx.Response(
                200,
                json={
                    "apiVersion": "apiextensions.k8s.io/v1",
                    "kind": "ConversionReview",
                    "response": {
                        "uid": uid,
                        "result": {
                            "status": "Failure",
                            "message": f"cannot convert {', '.join(blocking)}",
                        },
                    },
                },
            )

        converted = [convert(o) for o in review["objects"]]
        review_doc = {
            "apiVersion": "apiextensions.k8s.io/v1",
            "kind": "ConversionReview",
            "response": {
                "uid": uid,
                "convertedObjects": converted,
                "result": {"status": "Success"},
            },
        }
        if any(n in self.slow for n in names):
            return httpx.Response(
                200,
                content=self._segments(json.dumps(review_doc).encode("utf-8")),
                headers={"content-type": "application/json"},
            )
        return httpx.Response(200, json=review_doc)


# --------------------------------------------------------------------------- #
# Parsing
# --------------------------------------------------------------------------- #

def test_parse_json_array():
    candidates = parse_batch(json.dumps([make_object("a"), make_object("b")]))
    assert [c.name for c in candidates] == ["a", "b"]
    assert candidates[0].group == "backup.example.com"
    assert candidates[0].version == "v1alpha1"


def test_parse_single_object():
    assert len(parse_batch(json.dumps(make_object("solo")))) == 1


def test_parse_concatenated_pretty_printed_objects():
    text = json.dumps(make_object("a"), indent=2) + "\n" + json.dumps(make_object("b"), indent=2)
    candidates = parse_batch(text)
    assert [c.name for c in candidates] == ["a", "b"]


def test_parse_rejects_more_than_16():
    with pytest.raises(InputError, match="最多提交 16"):
        parse_batch(json.dumps([make_object(f"o{i}") for i in range(17)]))


def test_parse_rejects_duplicate_identity():
    with pytest.raises(InputError, match="身份重复"):
        parse_batch(json.dumps([make_object("dup"), make_object("dup")]))


def test_parse_rejects_core_group_object():
    obj = make_object("x")
    obj["apiVersion"] = "v1"
    with pytest.raises(InputError, match="<group>/<version>"):
        parse_batch(json.dumps([obj]))


def test_parse_rejects_missing_name():
    obj = make_object("x")
    del obj["metadata"]["name"]
    with pytest.raises(InputError, match="metadata.name"):
        parse_batch(json.dumps([obj]))


def test_parse_allows_same_name_in_different_namespaces():
    candidates = parse_batch(
        json.dumps([make_object("a", namespace="ns1"), make_object("a", namespace="ns2")])
    )
    assert len(candidates) == 2


def test_validate_target_and_budget():
    assert validate_target_api_version(" backup.example.com/v2 ") == TARGET
    with pytest.raises(InputError):
        validate_target_api_version("v2")
    assert validate_budget("8") == 8
    with pytest.raises(InputError):
        validate_budget(0)
    with pytest.raises(InputError):
        validate_budget(65)


# --------------------------------------------------------------------------- #
# Response validation
# --------------------------------------------------------------------------- #

def _candidates(*names):
    return parse_batch(json.dumps([make_object(n) for n in names]))


def _review_for(candidates, uid="uid-1"):
    return build_conversion_review([c.raw for c in candidates], TARGET, uid=uid)


def test_inspect_accepts_valid_response():
    cands = _candidates("a", "b")
    review = _review_for(cands)
    response = {
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "ConversionReview",
        "response": {
            "uid": "uid-1",
            "convertedObjects": [convert(c.raw) for c in cands],
            "result": {"status": "Success"},
        },
    }
    verdict, _ = inspect_conversion_review(response, "uid-1", cands, TARGET)
    assert verdict == "accepted"


def test_inspect_rejects_uid_mismatch():
    cands = _candidates("a")
    review = _review_for(cands)
    response = {
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "ConversionReview",
        "response": {"uid": "other", "convertedObjects": [convert(cands[0].raw)]},
    }
    with pytest.raises(InvalidResponse, match="UID"):
        inspect_conversion_review(response, "uid-1", cands, TARGET)


def test_inspect_rejects_wrong_count():
    cands = _candidates("a", "b")
    response = {
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "ConversionReview",
        "response": {"uid": "uid-1", "convertedObjects": [convert(cands[0].raw)]},
    }
    with pytest.raises(InvalidResponse, match="数量"):
        inspect_conversion_review(response, "uid-1", cands, TARGET)


def test_inspect_rejects_wrong_order():
    cands = _candidates("a", "b")
    response = {
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "ConversionReview",
        "response": {
            "uid": "uid-1",
            "convertedObjects": [convert(cands[1].raw), convert(cands[0].raw)],
        },
    }
    with pytest.raises(InvalidResponse, match="顺序"):
        inspect_conversion_review(response, "uid-1", cands, TARGET)


def test_inspect_rejects_wrong_target_version():
    cands = _candidates("a")
    obj = convert(cands[0].raw)
    obj["apiVersion"] = "backup.example.com/v3"
    response = {
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "ConversionReview",
        "response": {"uid": "uid-1", "convertedObjects": [obj]},
    }
    with pytest.raises(InvalidResponse, match="apiVersion"):
        inspect_conversion_review(response, "uid-1", cands, TARGET)


def test_inspect_rejects_identity_drift():
    cands = _candidates("a")
    obj = convert(cands[0].raw)
    obj["metadata"]["name"] = "renamed"
    response = {
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "ConversionReview",
        "response": {"uid": "uid-1", "convertedObjects": [obj]},
    }
    with pytest.raises(InvalidResponse, match="metadata.name"):
        inspect_conversion_review(response, "uid-1", cands, TARGET)


def test_inspect_rejects_failure_with_converted_objects():
    cands = _candidates("a")
    response = {
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "ConversionReview",
        "response": {
            "uid": "uid-1",
            "convertedObjects": [convert(cands[0].raw)],
            "result": {"status": "Failure"},
        },
    }
    with pytest.raises(InvalidResponse, match="Failure"):
        inspect_conversion_review(response, "uid-1", cands, TARGET)


# --------------------------------------------------------------------------- #
# Engine behaviour
# --------------------------------------------------------------------------- #

def test_all_compatible_single_request():
    webhook = FakeWebhook()
    report = probe(webhook, [make_object("a"), make_object("b"), make_object("c")], budget=5)
    assert report.requests_used == 1
    assert report.batch_outcome == "accepted"
    assert report.summary() == {"compatible": 3, "incompatible": 0, "unverified": 0}
    assert len(webhook.calls) == 1


def test_batch_rejection_then_bisect_finds_legacy_object():
    webhook = FakeWebhook(legacy={"b"})
    report = probe(webhook, [make_object(n) for n in "abcd"], budget=20)
    statuses = {f.candidate.name: f.status for f in report.objects}
    assert statuses == {"a": "compatible", "b": "incompatible", "c": "compatible", "d": "compatible"}
    assert report.batch_outcome == "rejected"
    assert report.requests_used == len(webhook.calls)
    # Each object was either accepted inside a group probe or sent alone.
    single_probed = {idx for call, record in zip(webhook.calls, report.requests) if len(call) == 1 for idx in record.object_indexes}
    for finding in report.objects:
        if finding.status == "compatible" and finding.candidate.index not in single_probed:
            assert any(finding.candidate.index in r.object_indexes and r.outcome == "accepted" for r in report.requests)
    assert report.summary()["unverified"] == 0


def test_two_legacy_objects_are_both_pinpointed():
    webhook = FakeWebhook(legacy={"b", "d"})
    report = probe(webhook, [make_object(n) for n in "abcde"], budget=20)
    statuses = {f.candidate.name: f.status for f in report.objects}
    assert statuses["b"] == "incompatible"
    assert statuses["d"] == "incompatible"
    assert statuses["a"] == statuses["c"] == statuses["e"] == "compatible"


def test_single_object_rejection_is_incompatible():
    webhook = FakeWebhook(legacy={"solo"})
    report = probe(webhook, [make_object("solo")], budget=3)
    assert report.requests_used == 1
    assert report.objects[0].status == "incompatible"
    assert "明确拒绝" in report.objects[0].reason


def test_budget_exhaustion_marks_unverified():
    webhook = FakeWebhook(legacy={"a"})
    report = probe(webhook, [make_object(n) for n in "abc"], budget=1)
    assert report.requests_used == 1
    assert report.budget_exhausted is True
    assert report.summary()["unverified"] == 3
    assert report.summary()["incompatible"] == 0  # no evidence, no accusation


def test_budget_exhaustion_midway_keeps_found_evidence():
    webhook = FakeWebhook(legacy={"b"})
    report = probe(webhook, [make_object(n) for n in "abcd"], budget=4)
    # batch -> [a,b] -> a -> b : exactly 4 requests.
    assert report.requests_used == 4
    statuses = {f.candidate.name: f.status for f in report.objects}
    assert statuses["b"] == "incompatible"
    assert statuses["c"] == statuses["d"] == "unverified"
    assert report.budget_exhausted is True


def test_timeout_marks_unverified():
    webhook = FakeWebhook(mode="timeout")
    report = probe(webhook, [make_object("a")], budget=2)
    assert report.requests_used == 1
    assert report.objects[0].status == "unverified"
    assert "超时" in report.objects[0].reason
    assert report.batch_outcome == "error"


def test_http_error_marks_unverified():
    webhook = FakeWebhook(mode="http500")
    report = probe(webhook, [make_object("a")], budget=2)
    assert report.objects[0].status == "unverified"
    assert "HTTP 500" in report.objects[0].reason


def test_non_json_response_marks_unverified():
    webhook = FakeWebhook(mode="not-json")
    report = probe(webhook, [make_object("a")], budget=2)
    assert report.objects[0].status == "unverified"
    assert "JSON" in report.objects[0].reason


def test_invalid_uid_response_marks_unverified():
    webhook = FakeWebhook(mode="wrong-uid")
    report = probe(webhook, [make_object("a")], budget=2)
    assert report.objects[0].status == "unverified"
    assert report.batch_outcome == "invalid"
    assert "UID" in report.objects[0].reason


def test_budget_exhaustion_reason_names_the_rejecting_request():
    objects = [make_object(f"o{i}") for i in range(16)]
    objects[7]["spec"]["storage"] = {"legacyVolume": "v"}
    webhook = FakeWebhook(legacy={"o7"})
    report = probe(webhook, objects, budget=5)
    assert report.requests_used == 5
    by_name = {f.candidate.name: f for f in report.objects}
    assert by_name["o7"].status == "unverified"
    assert "第 4 次请求" in by_name["o7"].reason
    assert report.budget_exhausted is True
    # Objects outside the unresolved branch are still resolved honestly.
    assert by_name["o0"].status == "compatible"


def test_reordered_response_marks_unverified():
    webhook = FakeWebhook(mode="reorder")
    report = probe(webhook, [make_object("a"), make_object("b")], budget=2)
    assert report.requests_used == 1
    assert report.batch_outcome == "invalid"
    assert report.summary()["unverified"] == 2


def test_every_request_consumes_budget_exactly():
    webhook = FakeWebhook(legacy={"b"})
    report = probe(webhook, [make_object(n) for n in "abcdefgh"], budget=15)
    assert report.requests_used == len(webhook.calls)
    assert report.requests_used <= 15
    assert [r.seq for r in report.requests] == list(range(1, report.requests_used + 1))


def test_batch_outcome_preserved_for_display():
    webhook = FakeWebhook(legacy={"a"})
    report = probe(webhook, [make_object("a"), make_object("b")], budget=10)
    assert report.batch_outcome == "rejected"
    assert report.batch_uid == report.requests[0].uid
    assert report.batch_reason
    assert report.requests[0].scope == "batch"


# --------------------------------------------------------------------------- #
# Total-deadline timeout (segmented / chunked response bodies)
# --------------------------------------------------------------------------- #

def test_segmented_slow_body_times_out_even_though_each_gap_is_short():
    # 60ms chunks with 50ms gaps: no single pause exceeds the 0.35s timeout,
    # but the full body needs roughly 1.2s to arrive.
    webhook = ChunkedWebhook(slow={"a", "b"}, chunk_interval=0.05, chunk_size=24)
    started = time.monotonic()
    report = probe(webhook, [make_object("a"), make_object("b")], budget=3, timeout=0.35)
    elapsed = time.monotonic() - started

    assert report.requests_used == 1  # the timed-out attempt still counts once
    assert report.summary() == {"compatible": 0, "incompatible": 0, "unverified": 2}
    assert all("超时" in f.reason for f in report.objects)
    assert report.batch_outcome == "error"
    assert report.requests[0].outcome == "error"
    # Interrupted at the total deadline, not after waiting for every chunk.
    assert elapsed < 1.0
    assert any("停止拆分" in note for note in report.notes)


def test_timeout_on_subgroup_stops_splitting_and_preserves_sibling_evidence():
    objects = [make_object(n) for n in "abcd"]
    webhook = ChunkedWebhook(
        slow={"a", "b"}, legacy={"c"}, chunk_interval=0.05, chunk_size=24
    )
    report = probe(webhook, objects, budget=20, timeout=0.35)

    by_name = {f.candidate.name: f for f in report.objects}
    # The slow half ([a, b]) times out and is never split further.
    assert by_name["a"].status == by_name["b"].status == "unverified"
    assert all("超时" in f.reason for f in (by_name["a"], by_name["b"]))
    # The other half keeps using the remaining budget with fresh deadlines.
    assert by_name["c"].status == "incompatible"
    assert by_name["d"].status == "compatible"
    # Batch rejected immediately; timeout appears on a group request only.
    assert report.requests[0].outcome == "rejected"
    timeout_requests = [r for r in report.requests if r.outcome == "error"]
    assert len(timeout_requests) == 1
    assert timeout_requests[0].scope == "group"
    assert timeout_requests[0].object_indexes == [1, 2]
    # Nothing was sent for the timed-out group's would-be halves.
    assert not any(len(r.object_indexes) == 1 and r.object_indexes[0] in (1, 2)
                   for r in report.requests)


def test_each_callback_deadline_starts_when_that_request_is_sent():
    # Two slow attempts in different branches (subgroup [a, b] and single d),
    # each slower than the 0.25s deadline but far below twice it: a shared
    # clock would kill the later attempt early; per-request timers let both run
    # their full deadline. The batch and the other branch reject immediately.
    objects = [make_object(n) for n in "abcd"]
    webhook = ChunkedWebhook(
        slow={"a", "b", "d"},
        legacy={"c"},
        chunk_interval=0.04,
        chunk_size=16,
    )
    started = time.monotonic()
    report = probe(webhook, objects, budget=8, timeout=0.25)
    elapsed = time.monotonic() - started

    # batch reject -> [a,b] timeout -> [c,d] reject -> c single reject ->
    # d single slow timeout.
    assert report.requests_used == 5
    assert [r.outcome for r in report.requests] == [
        "rejected",
        "error",
        "rejected",
        "rejected",
        "error",
    ]
    by_name = {f.candidate.name: f for f in report.objects}
    assert by_name["c"].status == "incompatible"
    assert by_name["a"].status == by_name["b"].status == by_name["d"].status == "unverified"
    # Each timed-out callback got its own ~0.25s window rather than a shared one.
    assert elapsed >= 0.45
    assert elapsed < 1.2


def test_chunked_body_finished_in_time_is_accepted_normally():
    webhook = ChunkedWebhook(slow={"a", "b"}, chunk_interval=0.01, chunk_size=32)
    report = probe(webhook, [make_object("a"), make_object("b")], budget=3, timeout=2.0)
    assert report.requests_used == 1
    assert report.batch_outcome == "accepted"
    assert report.summary() == {"compatible": 2, "incompatible": 0, "unverified": 0}
