"""FastAPI workbench API & watermarked HTML preview (Contract v1 Task 3/5)."""

from __future__ import annotations

from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

from app.core import WorkbenchStore

app = FastAPI(title="Rider Recruiter Workbench Demo (Contract v1)", version="0.1.0")
store = WorkbenchStore()


class ApiError(Exception):
    def __init__(self, status_code: int, code: str, message: str) -> None:
        self.status_code = status_code
        self.code = code
        self.message = message


@app.exception_handler(ApiError)
async def api_error_handler(_: Request, exc: ApiError) -> JSONResponse:
    return JSONResponse(status_code=exc.status_code, content={"code": exc.code, "message": exc.message})


class ImportLeadsIn(BaseModel):
    csv_text: str


class TransitionIn(BaseModel):
    status: str
    reason: str = ""


class BookingIn(BaseModel):
    candidate_id: str
    station_id: str
    slot_start: str = "2026-12-22T10:00:00"


class DetokenizeIn(BaseModel):
    actor: str = "rec_alice"
    reason: str = Field(default="")


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/api/v1/leads/import")
def import_leads(req: ImportLeadsIn) -> dict[str, int]:
    return store.import_leads_csv(req.csv_text)


@app.get("/api/v1/candidates")
def list_candidates() -> dict[str, Any]:
    return {
        "items": [
            {
                "id": c.id,
                "name_masked": c.name_masked,
                "phone_masked": c.phone_masked,
                "station_id": c.station_id,
                "assignee": c.assignee,
                "status": c.status,
            }
            for c in store.candidates.values()
        ]
    }


@app.post("/api/v1/candidates/{candidate_id}/transition")
def transition_candidate(candidate_id: str, req: TransitionIn) -> dict[str, str]:
    try:
        c = store.transition(candidate_id, req.status, req.reason)
        return {"id": c.id, "status": c.status}
    except KeyError:
        raise ApiError(404, "CANDIDATE_NOT_FOUND", "Candidate not found")
    except ValueError as e:
        raise ApiError(422, str(e), "Reason is required when rejecting a candidate")
    except RuntimeError as e:
        raise ApiError(409, "INVALID_TRANSITION", str(e))


@app.post("/api/v1/bookings")
def create_booking(req: BookingIn) -> dict[str, str]:
    try:
        b = store.book_slot_atomic(req.candidate_id, req.station_id, req.slot_start)
        return {"id": b.id, "station_id": b.station_id, "status": b.status}
    except KeyError:
        raise ApiError(404, "STATION_NOT_FOUND", "Station not found")
    except OverflowError:
        raise ApiError(409, "QUOTA_EXHAUSTED", "No remaining quota at station")


@app.post("/api/v1/candidates/{candidate_id}/detokenize")
def detokenize_phone(candidate_id: str, req: DetokenizeIn) -> dict[str, str]:
    try:
        raw = store.detokenize_phone(candidate_id, req.actor, req.reason)
        return {"phone": raw}
    except ValueError:
        raise ApiError(422, "REASON_REQUIRED", "Viewing full phone requires a non-empty reason")
    except KeyError:
        raise ApiError(404, "CANDIDATE_NOT_FOUND", "Candidate not found")


@app.get("/workbench", response_class=HTMLResponse)
def watermarked_workbench_preview() -> str:
    return """<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><title>招聘工作台（水印预览）</title>
<style>
body{font-family:system-ui;margin:0;padding:24px;background:#f5f7fa;position:relative;min-height:100vh}
.wm{position:fixed;inset:0;pointer-events:none;background-image:repeating-linear-gradient(-30deg,transparent 0 120px,rgba(0,0,0,0.03) 120px 121px);display:grid;grid-template-columns:repeat(3,1fr);gap:80px;padding:60px;opacity:.14;font-size:15px;transform:rotate(-18deg)}
</style></head><body>
<div class="wm"><span>张专员 · EMP001 · 2026-12-21</span><span>张专员 · EMP001 · 2026-12-21</span><span>张专员 · EMP001 · 2026-12-21</span></div>
<h1>招聘工作台 Demo（默认掩码 + 个人水印）</h1>
<p>候选人手机号默认展示 <code>138****8000</code>；查看完整号码须填写理由并调用保险箱 detokenize，关闭即销毁。</p>
</body></html>"""
