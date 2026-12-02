"""End-to-end tests: FastAPI page -> HTTP -> sample webhook in-process."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import app.main as page_app  # noqa: E402
from sample_webhook import main as webhook_app  # noqa: E402

TARGET = "backup.example.com/v2"
SAMPLES = Path(__file__).resolve().parent.parent / "samples"


@pytest.fixture()
def client(monkeypatch):
    """Route page requests to the sample webhook through an in-process transport."""
    webhook_client = TestClient(webhook_app.app)

    def handler(request: httpx.Request) -> httpx.Response:
        response = webhook_client.post(
            str(request.url), content=request.content, headers={"content-type": "application/json"}
        )
        return httpx.Response(
            response.status_code, content=response.content, headers={"content-type": "application/json"}
        )

    real_run_probe = page_app.run_probe

    def patched_run_probe(*args, **kwargs):
        kwargs["transport"] = httpx.MockTransport(handler)
        return real_run_probe(*args, **kwargs)

    monkeypatch.setattr(page_app, "run_probe", patched_run_probe)
    monkeypatch.setattr(page_app, "WEBHOOK_TIMEOUT_SECONDS", 5.0)
    return TestClient(page_app.app)


def post_batch(client, objects, budget=20, target=TARGET):
    payload = {
        "objects": json.dumps(objects),
        "target_api_version": target,
        "max_requests": str(budget),
    }
    return client.post("/convert-check", data=payload)


def test_index_page_renders(client):
    response = client.get("/")
    assert response.status_code == 200
    assert "CRD 转换兼容性预检" in response.text
    assert "回调次数上限" in response.text


def test_healthz(client):
    assert client.get("/healthz").json() == {"status": "ok"}


def test_full_batch_accepted(client):
    objects = json.loads((SAMPLES / "healthy-batch.json").read_text())
    response = post_batch(client, objects, budget=4)
    assert response.status_code == 200
    html = response.text
    assert "可转换" in html
    assert 'id="requests-used">1<' in html
    assert "不兼容（需先改）" in html
    # 2 compatible, no incompatible, no unverified
    assert '<span class="stat-value">2</span>' in html


def test_batch_with_legacy_object_locates_it(client):
    objects = json.loads((SAMPLES / "backup-policies.json").read_text())
    response = post_batch(client, objects, budget=20)
    assert response.status_code == 200
    html = response.text
    assert "整批被拒，已分组复查" in html
    assert "weekly-archive" in html
    assert "legacy-fileserver" in html
    assert "spec.retention.legacyDays" in html
    assert "spec.storage.legacyVolume" in html
    assert "单独提交时被明确拒绝" in html
    assert 'id="requests-used">9<' in html


def test_budget_exhaustion_leaves_unverified(client):
    objects = json.loads((SAMPLES / "backup-policies.json").read_text())
    response = post_batch(client, objects, budget=3)
    assert response.status_code == 200
    assert "预算已用尽" in response.text
    assert "待核实" in response.text


def test_invalid_target_rejected(client):
    objects = json.loads((SAMPLES / "healthy-batch.json").read_text())
    response = post_batch(client, objects, target="v2")
    assert response.status_code == 400
    assert "目标 apiVersion" in response.text


def test_invalid_json_rejected(client):
    response = client.post(
        "/convert-check",
        data={
            "objects": "[{not json",
            "target_api_version": TARGET,
            "max_requests": "4",
        },
    )
    assert response.status_code == 400
    assert "解析失败" in response.text


def test_json_api_returns_structured_report(client):
    objects = json.loads((SAMPLES / "backup-policies.json").read_text())
    response = client.post(
        "/api/convert-check",
        json={
            "objects": objects,
            "target_api_version": TARGET,
            "max_requests": 20,
            "webhook_url": "http://webhook.test/convert",
        },
    )
    assert response.status_code == 200
    body = response.json()
    assert body["summary"] == {"compatible": 3, "incompatible": 2, "unverified": 0}
    assert body["requests_used"] == 9
    by_name = {o["name"]: o for o in body["objects"]}
    assert by_name["weekly-archive"]["status"] == "incompatible"
    assert by_name["legacy-fileserver"]["status"] == "incompatible"
    assert body["batch_outcome"] == "rejected"


def test_segmented_slow_reply_times_out_and_stops_splitting(client, monkeypatch):
    """End-to-end through the JSON API with the real sample webhook.

    The webhook streams the slow subgroup's success body in short-spaced
    chunks; the full body outlasts the total deadline even though no single
    inter-chunk pause does. The batch itself is rejected immediately because it
    also contains a legacy object.
    """
    monkeypatch.setattr(
        "sample_webhook.main.SLOW_CHUNKS_SECONDS", 0.6
    )
    monkeypatch.setattr("sample_webhook.main.SLOW_CHUNK_INTERVAL", 0.05)
    monkeypatch.setattr(page_app, "WEBHOOK_TIMEOUT_SECONDS", 0.3)
    objects = json.loads((SAMPLES / "slow-chunks-demo.json").read_text())

    response = client.post(
        "/api/convert-check",
        json={"objects": objects, "target_api_version": TARGET, "max_requests": 20},
    )
    assert response.status_code == 200
    body = response.json()
    by_name = {o["name"]: o for o in body["objects"]}

    # First request: whole batch rejected quickly (legacy field present).
    assert body["batch_outcome"] == "rejected"
    # Slow half: segmented body exceeds the total deadline -> unverified,
    # and that group is never split (no single-object requests for it).
    assert by_name["slow-streaming-db"]["status"] == "unverified"
    assert "超时" in by_name["slow-streaming-db"]["reason"]
    assert by_name["tenant-config"]["status"] == "unverified"
    # Other half keeps the remaining budget and reaches individual evidence.
    assert by_name["weekly-archive"]["status"] == "incompatible"
    assert by_name["ci-cache"]["status"] == "compatible"
    timeout_records = [r for r in body["requests"] if r["outcome"] == "error"]
    assert len(timeout_records) == 1
    assert timeout_records[0]["object_indexes"] == [1, 2]
    assert timeout_records[0]["scope"] == "group"
    # The timed-out attempt still consumed one unit of the budget.
    assert body["requests_used"] == len(body["requests"])
    assert any("停止拆分" in note for note in body["notes"])


def test_segmented_slow_reply_renders_on_html_page(client, monkeypatch):
    monkeypatch.setattr("sample_webhook.main.SLOW_CHUNKS_SECONDS", 0.6)
    monkeypatch.setattr("sample_webhook.main.SLOW_CHUNK_INTERVAL", 0.05)
    monkeypatch.setattr(page_app, "WEBHOOK_TIMEOUT_SECONDS", 0.3)
    objects = json.loads((SAMPLES / "slow-chunks-demo.json").read_text())

    response = post_batch(client, objects, budget=20)
    assert response.status_code == 200
    html = response.text
    assert "整批被拒，已分组复查" in html
    assert "超时" in html
    assert "停止拆分" in html
    assert "slow-streaming-db" in html
    assert "weekly-archive" in html
