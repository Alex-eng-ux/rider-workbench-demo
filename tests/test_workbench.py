"""Tests for 100-lead CSV dedup, full 8x8 state matrix, 50-vs-5 concurrency booking lock & HMAC outbox."""

from __future__ import annotations

import concurrent.futures
import hashlib
import hmac

import pytest
from fastapi.testclient import TestClient

from app.core import STATES, VALID_TRANSITIONS, WorkbenchStore, can_transition
from app.main import app


def test_100_leads_import_dedup_and_round_robin():
    s = WorkbenchStore()
    rows = ["name,phone,station_id,source_channel"]
    # 90 unique + 10 duplicates = 100 rows
    for i in range(90):
        rows.append(f"候选人{i},1380000{i:04d},st_001,poster")
    for i in range(10):
        rows.append(f"重复{i},1380000{i:04d},st_001,poster")
    res = s.import_leads_csv("\n".join(rows))
    assert res == {"total": 100, "imported": 90, "duplicates": 10}
    assignees = [c.assignee for c in s.candidates.values()]
    assert assignees.count("rec_alice") == 45
    assert assignees.count("rec_bob") == 45


@pytest.mark.parametrize("src", STATES)
@pytest.mark.parametrize("dst", STATES)
def test_state_machine_all_64_pairs(src: str, dst: str):
    expected = dst in VALID_TRANSITIONS[src]
    assert can_transition(src, dst) is expected


def test_concurrent_50_requests_for_5_quota_zero_oversell():
    s = WorkbenchStore()
    s.stations["st_001"].open_quota = 5
    results = []

    def try_book(idx: int) -> bool:
        try:
            s.book_slot_atomic(f"cand_{idx}", "st_001", "2026-12-22T10:00:00")
            return True
        except OverflowError:
            return False

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        results = list(ex.map(try_book, range(50)))

    assert sum(results) == 5
    assert s.stations["st_001"].open_quota == 0
    assert len(s.bookings) == 5


def test_outbox_hmac_retry_and_idempotency():
    s = WorkbenchStore(webhook_secret="test-secret")
    s.import_leads_csv("name,phone,station_id\n王五,13912345678,st_001")
    seen_ids: set[str] = set()
    calls = {"n": 0}

    def flaky_receiver(event_id: str, body: bytes, sig: str) -> bool:
        calls["n"] += 1
        expected = "sha256=" + hmac.new(b"test-secret", body, hashlib.sha256).hexdigest()
        assert sig == expected
        if calls["n"] == 1:
            return False  # simulate transient 500
        seen_ids.add(event_id)
        return True

    stats = s.dispatch_outbox(flaky_receiver)
    assert stats == {"sent": 1, "retried": 1}
    assert len(seen_ids) == 1
    # Re-dispatching does not re-send already delivered events
    assert s.dispatch_outbox(flaky_receiver) == {"sent": 0, "retried": 0}


def test_reject_and_detokenize_require_reason():
    client = TestClient(app)
    client.post("/api/v1/leads/import", json={"csv_text": "name,phone,station_id\n李四,13700001234,st_001"})
    items = client.get("/api/v1/candidates").json()["items"]
    cid = items[0]["id"]
    assert items[0]["phone_masked"] == "137****1234"
    assert client.post(f"/api/v1/candidates/{cid}/transition", json={"status": "rejected", "reason": "  "}).status_code == 422
    assert client.post(f"/api/v1/candidates/{cid}/detokenize", json={"reason": ""}).status_code == 422
    assert client.post(f"/api/v1/candidates/{cid}/detokenize", json={"reason": "预约核实"}).status_code == 200
