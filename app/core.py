"""Candidate state machine, lead dedup, atomic booking lock, and HMAC outbox events."""

from __future__ import annotations

import csv
import hashlib
import hmac
import io
import json
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

STATES = ("new", "collecting", "complete", "booked", "interviewed", "hired", "rejected", "handoff")

VALID_TRANSITIONS: dict[str, set[str]] = {
    "new": {"collecting", "handoff", "rejected"},
    "collecting": {"complete", "handoff", "rejected"},
    "complete": {"booked", "handoff", "rejected"},
    "booked": {"interviewed", "complete", "handoff", "rejected"},
    "interviewed": {"hired", "rejected", "handoff"},
    "hired": set(),
    "rejected": set(),
    "handoff": {"collecting", "complete", "booked", "interviewed", "rejected"},
}


def can_transition(src: str, dst: str) -> bool:
    return src in VALID_TRANSITIONS and dst in VALID_TRANSITIONS[src]


def mock_tokenize(raw: str) -> tuple[str, str]:
    tok = "tok_ph_" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12]
    masked = f"{raw[:3]}****{raw[-4:]}" if len(raw) >= 11 else "****"
    return tok, masked


def sign_webhook(secret: str, raw_body: bytes) -> str:
    return "sha256=" + hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()


@dataclass
class Candidate:
    id: str
    name_masked: str
    phone_token: str
    phone_masked: str
    phone_raw_vault_mock: str
    station_id: str
    assignee: str
    source_channel: str
    status: str = "new"
    reject_reason: str | None = None


@dataclass
class Station:
    id: str
    name: str
    area: str
    open_quota: int


@dataclass
class Booking:
    id: str
    candidate_id: str
    station_id: str
    slot_start: str
    status: str = "booked"


@dataclass
class OutboxEvent:
    event_id: str
    event_type: str
    payload: dict[str, Any]
    delivered: bool = False
    attempts: int = 0


class WorkbenchStore:
    def __init__(self, webhook_secret: str = "demo-hmac-secret") -> None:
        self._lock = threading.Lock()
        self.webhook_secret = webhook_secret
        self.stations: dict[str, Station] = {
            "st_001": Station("st_001", "朝阳三里屯站（合成）", "east", 5),
            "st_002": Station("st_002", "海淀中关村站（合成）", "west", 8),
        }
        self.recruiters = ["rec_alice", "rec_bob"]
        self._rr_idx = 0
        self.candidates: dict[str, Candidate] = {}
        self.by_phone_token: dict[str, str] = {}
        self.bookings: dict[str, Booking] = {}
        self.outbox: list[OutboxEvent] = []
        self.detokenize_logs: list[dict[str, str]] = []

    def _emit(self, event_type: str, payload: dict[str, Any]) -> OutboxEvent:
        ev = OutboxEvent(event_id=str(uuid.uuid4()), event_type=event_type, payload=payload)
        self.outbox.append(ev)
        return ev

    def _next_assignee(self) -> str:
        name = self.recruiters[self._rr_idx % len(self.recruiters)]
        self._rr_idx += 1
        return name

    def import_leads_csv(self, csv_text: str) -> dict[str, int]:
        reader = csv.DictReader(io.StringIO(csv_text.strip()))
        total = imported = duplicates = 0
        with self._lock:
            for row in reader:
                total += 1
                phone = (row.get("phone") or "").strip()
                name = (row.get("name") or "测试").strip()
                station_id = (row.get("station_id") or "st_001").strip()
                channel = (row.get("source_channel") or "batch_csv").strip()
                tok, masked = mock_tokenize(phone)
                if tok in self.by_phone_token:
                    duplicates += 1
                    continue
                cid = str(uuid.uuid4())
                cand = Candidate(
                    id=cid,
                    name_masked=name[0] + "**",
                    phone_token=tok,
                    phone_masked=masked,
                    phone_raw_vault_mock=phone,
                    station_id=station_id if station_id in self.stations else "st_001",
                    assignee=self._next_assignee(),
                    source_channel=channel,
                    status="new",
                )
                self.candidates[cid] = cand
                self.by_phone_token[tok] = cid
                self._emit("candidate.created", {"candidate_id": cid, "station_id": cand.station_id, "assignee": cand.assignee})
                imported += 1
        return {"total": total, "imported": imported, "duplicates": duplicates}

    def transition(self, candidate_id: str, target_status: str, reason: str = "") -> Candidate:
        with self._lock:
            cand = self.candidates.get(candidate_id)
            if not cand:
                raise KeyError("CANDIDATE_NOT_FOUND")
            if target_status == "rejected" and not reason.strip():
                raise ValueError("REJECT_REASON_REQUIRED")
            if not can_transition(cand.status, target_status):
                raise RuntimeError(f"INVALID_TRANSITION:{cand.status}->{target_status}")
            cand.status = target_status
            if target_status == "rejected":
                cand.reject_reason = reason.strip()
            ev_type = "handoff.requested" if target_status == "handoff" else (
                "candidate.completed" if target_status == "complete" else "candidate.updated"
            )
            self._emit(ev_type, {"candidate_id": cand.id, "status": cand.status})
            return cand

    def book_slot_atomic(self, candidate_id: str, station_id: str, slot_start: str) -> Booking:
        """Atomic lock simulates SELECT ... FOR UPDATE ensuring zero overselling."""
        with self._lock:
            st = self.stations.get(station_id)
            if not st:
                raise KeyError("STATION_NOT_FOUND")
            if st.open_quota <= 0:
                raise OverflowError("QUOTA_EXHAUSTED")
            st.open_quota -= 1
            bk = Booking(id=str(uuid.uuid4()), candidate_id=candidate_id, station_id=station_id, slot_start=slot_start)
            self.bookings[bk.id] = bk
            self._emit("booking.created", {"booking_id": bk.id, "station_id": station_id, "candidate_id": candidate_id})
            return bk

    def detokenize_phone(self, candidate_id: str, actor: str, reason: str) -> str:
        if not reason.strip():
            raise ValueError("REASON_REQUIRED")
        cand = self.candidates.get(candidate_id)
        if not cand:
            raise KeyError("CANDIDATE_NOT_FOUND")
        self.detokenize_logs.append(
            {"candidate_id": candidate_id, "actor": actor, "reason": reason.strip(), "at": datetime.now(timezone.utc).isoformat()}
        )
        return cand.phone_raw_vault_mock

    def dispatch_outbox(self, sender_fn) -> dict[str, int]:
        sent = retried = 0
        for ev in self.outbox:
            if ev.delivered:
                continue
            body = json.dumps({"event_id": ev.event_id, "event_type": ev.event_type, "payload": ev.payload}, ensure_ascii=False).encode("utf-8")
            sig = sign_webhook(self.webhook_secret, body)
            for _ in range(3):
                ev.attempts += 1
                if sender_fn(ev.event_id, body, sig):
                    ev.delivered = True
                    sent += 1
                    break
                retried += 1
        return {"sent": sent, "retried": retried}
