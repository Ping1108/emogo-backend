"""EmoGo backend — FastAPI + MongoDB.

Collects three kinds of experience-sampling data from the EmoGo app:
  * sentiments  (structured, active)    — mood questionnaire answers
  * gps         (structured, passive)   — lat/lng coordinates
  * vlogs       (unstructured, active)  — ~1-second video clips

Records taken at the same notification share a `moment_id`, so the dashboard
can show each sampling moment as one card (video + mood + place + time).
Every record carries a client-generated `id`; uploads are upserts, so the app
can safely retry after a network failure without creating duplicates.
"""

from __future__ import annotations

import asyncio
import csv
import io
import json
import os
import shutil
import subprocess
import tempfile
import time
import uuid
import zipfile
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from fastapi import FastAPI, File, Form, Header, HTTPException, Query, Request, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, Response
from pydantic import BaseModel, Field, field_validator

from . import db

LOCAL_TZ = ZoneInfo(os.environ.get("DISPLAY_TZ", "Asia/Taipei"))
MAX_VLOG_BYTES = 15 * 1024 * 1024  # MongoDB documents are capped at 16 MB
REQUIRED_RECORDS = 3
REQUIRED_SPAN_HOURS = 12
KINDS = ("vlogs", "sentiments", "gps")

STARTED_AT = datetime.now(timezone.utc)
REQUEST_LOG: deque[dict[str, Any]] = deque(maxlen=50)
DASHBOARD_HTML = (Path(__file__).parent / "dashboard.html").read_text(encoding="utf-8")


# --------------------------------------------------------------------------- #
# App setup
# --------------------------------------------------------------------------- #
@asynccontextmanager
async def lifespan(app: FastAPI):
    created_here = False
    if db.database() is None:
        db.connect()
        created_here = True
    database = db.database()
    for kind in KINDS:
        await database[kind].create_index([("device_id", 1), ("recorded_at", 1)])
        await database[kind].create_index("moment_id")
    yield
    if created_here:
        await db.close()


app = FastAPI(
    title="EmoGo Backend",
    description="Experience-sampling backend for the EmoGo app: vlogs, sentiments and GPS.",
    version="1.0.0",
    lifespan=lifespan,
)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


@app.middleware("http")
async def log_requests(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    path = request.url.path
    if not path.startswith("/api/server") and path != "/favicon.ico":
        REQUEST_LOG.appendleft(
            {
                "at": datetime.now(timezone.utc).isoformat(),
                "method": request.method,
                "path": path,
                "status": response.status_code,
                "ms": round((time.perf_counter() - start) * 1000, 1),
            }
        )
    return response


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def as_utc(value: datetime) -> datetime:
    """Treat naive datetimes as UTC; convert aware ones to UTC."""
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def iso(value: datetime | None) -> str | None:
    return as_utc(value).isoformat() if value else None


def local_str(value: datetime | None) -> str:
    return as_utc(value).astimezone(LOCAL_TZ).strftime("%Y-%m-%d %H:%M:%S") if value else ""


def public(doc: dict[str, Any]) -> dict[str, Any]:
    """Mongo document -> JSON-friendly dict."""
    out = {"id": doc["_id"]}
    for key, value in doc.items():
        if key == "_id":
            continue
        out[key] = iso(value) if isinstance(value, datetime) else value
    return out


def device_filter(device_id: str | None) -> dict[str, Any]:
    return {"device_id": device_id} if device_id else {}


async def upsert(kind: str, doc: dict[str, Any]) -> dict[str, Any]:
    doc_id = doc.pop("_id")
    await db.database()[kind].update_one(
        {"_id": doc_id},
        {"$set": doc, "$setOnInsert": {"received_at": datetime.now(timezone.utc)}},
        upsert=True,
    )
    return {"id": doc_id, "status": "stored"}


def ffmpeg_exe() -> str | None:
    try:
        import imageio_ffmpeg  # ships a static ffmpeg binary, so it works on Render too

        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:
        return shutil.which("ffmpeg")


def make_browser_playable(data: bytes, suffix: str) -> bytes | None:
    """Re-encode the audio track to AAC in an MP4 container; the video track is copied untouched.

    Android phones/emulators often record vlog audio as AMR-NB, which no browser can play,
    so the dashboard would show the clip as silent. Returns None if conversion isn't possible.
    """
    exe = ffmpeg_exe()
    if not exe:
        return None
    with tempfile.TemporaryDirectory() as tmp:
        src, dst = Path(tmp) / f"in{suffix or '.mp4'}", Path(tmp) / "out.mp4"
        src.write_bytes(data)
        cmd = [exe, "-v", "error", "-y", "-i", str(src), "-map", "0:v:0", "-map", "0:a:0?",
               "-c:v", "copy", "-c:a", "aac", "-b:a", "96k", "-ar", "44100", "-movflags", "+faststart", str(dst)]
        try:
            subprocess.run(cmd, check=True, capture_output=True, timeout=60)
        except (subprocess.SubprocessError, OSError):
            return None
        out = dst.read_bytes() if dst.exists() else b""
        return out or None


async def fetch(kind: str, device_id: str | None, limit: int = 5000) -> list[dict[str, Any]]:
    cursor = db.database()[kind].find(device_filter(device_id)).sort("recorded_at", 1).limit(limit)
    return await cursor.to_list(None)


# --------------------------------------------------------------------------- #
# Input models
# --------------------------------------------------------------------------- #
class RecordBase(BaseModel):
    id: str | None = Field(None, description="Client-generated unique id (UUID). Re-sending the same id updates instead of duplicating.")
    device_id: str = Field(..., min_length=1, max_length=100)
    moment_id: str | None = Field(None, max_length=100, description="Shared by the vlog, sentiment and GPS taken at the same notification.")
    recorded_at: datetime = Field(..., description="When the data was captured on the phone (ISO 8601).")

    @field_validator("recorded_at")
    @classmethod
    def _utc(cls, v: datetime) -> datetime:
        return as_utc(v)

    def to_doc(self) -> dict[str, Any]:
        data = self.model_dump()
        data["_id"] = data.pop("id") or str(uuid.uuid4())
        if not data.get("moment_id"):
            data["moment_id"] = data["_id"]
        return data


class SentimentIn(RecordBase):
    score: int = Field(..., ge=1, le=5, description="Mood on a 1 (very negative) to 5 (very positive) scale.")
    label: str | None = Field(None, max_length=50, description="Optional mood word, e.g. 'calm'.")
    note: str | None = Field(None, max_length=1000)


class GpsIn(RecordBase):
    lat: float = Field(..., ge=-90, le=90)
    lng: float = Field(..., ge=-180, le=180)
    accuracy: float | None = Field(None, ge=0, description="Horizontal accuracy in metres.")


class SyncIn(BaseModel):
    sentiments: list[SentimentIn] = []
    gps: list[GpsIn] = []


# --------------------------------------------------------------------------- #
# Upload endpoints (used by the app)
# --------------------------------------------------------------------------- #
@app.post("/api/sentiments", tags=["upload"], status_code=201)
async def create_sentiment(item: SentimentIn):
    return await upsert("sentiments", item.to_doc())


@app.post("/api/gps", tags=["upload"], status_code=201)
async def create_gps(item: GpsIn):
    return await upsert("gps", item.to_doc())


@app.post("/api/sync", tags=["upload"], status_code=201)
async def sync_batch(batch: SyncIn):
    """Upload many queued sentiment/GPS records at once (e.g. after being offline)."""
    for item in batch.sentiments:
        await upsert("sentiments", item.to_doc())
    for item in batch.gps:
        await upsert("gps", item.to_doc())
    return {"sentiments": len(batch.sentiments), "gps": len(batch.gps), "status": "stored"}


@app.post("/api/vlogs", tags=["upload"], status_code=201)
async def create_vlog(
    file: UploadFile = File(..., description="The video clip (.mp4 / .mov)."),
    device_id: str = Form(..., min_length=1, max_length=100),
    recorded_at: datetime = Form(...),
    moment_id: str | None = Form(None),
    id: str | None = Form(None),
    duration_ms: int | None = Form(None),
):
    data = await file.read()
    if not data:
        raise HTTPException(400, "Empty video file.")
    if len(data) > MAX_VLOG_BYTES:
        raise HTTPException(413, f"Video too large ({len(data)} bytes, limit {MAX_VLOG_BYTES}).")
    vlog_id = id or str(uuid.uuid4())
    filename = file.filename or f"{vlog_id}.mp4"
    content_type = file.content_type or "video/mp4"
    original_content_type = content_type
    converted = await asyncio.to_thread(make_browser_playable, data, Path(filename).suffix.lower())
    if converted:
        data, content_type = converted, "video/mp4"
        filename = Path(filename).with_suffix(".mp4").name
    database = db.database()
    await database["vlog_files"].update_one({"_id": vlog_id}, {"$set": {"data": data}}, upsert=True)
    return await upsert(
        "vlogs",
        {
            "_id": vlog_id,
            "device_id": device_id,
            "moment_id": moment_id or vlog_id,
            "recorded_at": as_utc(recorded_at),
            "filename": filename,
            "content_type": content_type,
            "original_content_type": original_content_type,
            "audio_converted": bool(converted),
            "size": len(data),
            "duration_ms": duration_ms,
        },
    )


# --------------------------------------------------------------------------- #
# Read endpoints
# --------------------------------------------------------------------------- #
@app.get("/api/sentiments", tags=["read"])
async def list_sentiments(device_id: str | None = None, limit: int = Query(1000, le=5000)):
    return [public(d) for d in await fetch("sentiments", device_id, limit)]


@app.get("/api/gps", tags=["read"])
async def list_gps(device_id: str | None = None, limit: int = Query(1000, le=5000)):
    return [public(d) for d in await fetch("gps", device_id, limit)]


@app.get("/api/vlogs", tags=["read"])
async def list_vlogs(device_id: str | None = None, limit: int = Query(1000, le=5000)):
    return [public(d) | {"url": f"/api/vlogs/{d['_id']}/file"} for d in await fetch("vlogs", device_id, limit)]


@app.get("/api/vlogs/{vlog_id}/file", tags=["read"])
async def get_vlog_file(vlog_id: str, request: Request, download: bool = False):
    """Stream one vlog. Supports HTTP Range requests, which Safari needs to play video."""
    database = db.database()
    meta = await database["vlogs"].find_one({"_id": vlog_id})
    blob = await database["vlog_files"].find_one({"_id": vlog_id})
    if not meta or not blob:
        raise HTTPException(404, "Vlog not found.")
    data: bytes = bytes(blob["data"])
    content_type = meta.get("content_type") or "video/mp4"
    if not download and content_type == "video/quicktime":
        content_type = "video/mp4"  # lets Chrome try to play H.264 .mov clips inline
    headers = {
        "Accept-Ranges": "bytes",
        "Content-Disposition": f'{"attachment" if download else "inline"}; filename="{meta.get("filename", vlog_id + ".mp4")}"',
    }
    size = len(data)
    range_header = request.headers.get("range")
    if range_header and range_header.startswith("bytes="):
        start_s, _, end_s = range_header[6:].split(",")[0].partition("-")
        if start_s:
            start = int(start_s)
            end = int(end_s) if end_s else size - 1
        else:  # suffix range: last N bytes
            start, end = max(size - int(end_s), 0), size - 1
        end = min(end, size - 1)
        if start > end:
            return Response(status_code=416, headers={"Content-Range": f"bytes */{size}"})
        headers["Content-Range"] = f"bytes {start}-{end}/{size}"
        return Response(data[start : end + 1], status_code=206, media_type=content_type, headers=headers)
    return Response(data, media_type=content_type, headers=headers)


@app.get("/api/moments", tags=["read"])
async def list_moments(device_id: str | None = None):
    """All records grouped by moment_id, newest first."""
    sentiments = await fetch("sentiments", device_id)
    gps = await fetch("gps", device_id)
    vlogs = await fetch("vlogs", device_id)
    moments: dict[str, dict[str, Any]] = {}

    def slot(doc: dict[str, Any]) -> dict[str, Any]:
        m = moments.setdefault(
            doc["moment_id"],
            {"moment_id": doc["moment_id"], "device_id": doc["device_id"], "recorded_at": doc["recorded_at"],
             "sentiment": None, "gps": None, "vlog": None},
        )
        m["recorded_at"] = min(as_utc(m["recorded_at"]), as_utc(doc["recorded_at"]))
        return m

    for d in sentiments:
        slot(d)["sentiment"] = public(d)
    for d in gps:
        slot(d)["gps"] = public(d)
    for d in vlogs:
        slot(d)["vlog"] = public(d) | {"url": f"/api/vlogs/{d['_id']}/file"}

    ordered = sorted(moments.values(), key=lambda m: m["recorded_at"], reverse=True)
    for m in ordered:
        m["recorded_at"] = iso(m["recorded_at"])
    return ordered


@app.get("/api/stats", tags=["read"])
async def stats(device_id: str | None = None):
    """Counts and time span per data type, checked against the homework requirement."""
    database = db.database()
    flt = device_filter(device_id)
    result: dict[str, Any] = {"required_records": REQUIRED_RECORDS, "required_span_hours": REQUIRED_SPAN_HOURS}
    all_met = True
    for kind in KINDS:
        count = await database[kind].count_documents(flt)
        first = await database[kind].find(flt).sort("recorded_at", 1).limit(1).to_list(1)
        last = await database[kind].find(flt).sort("recorded_at", -1).limit(1).to_list(1)
        t1 = as_utc(first[0]["recorded_at"]) if first else None
        tn = as_utc(last[0]["recorded_at"]) if last else None
        span = (tn - t1).total_seconds() / 3600 if t1 and tn else 0.0
        met = count >= REQUIRED_RECORDS and span > REQUIRED_SPAN_HOURS
        all_met &= met
        result[kind] = {"count": count, "first": iso(t1), "last": iso(tn), "span_hours": round(span, 2), "requirement_met": met}
    result["all_requirements_met"] = all_met
    devices: set[str] = set()
    for kind in KINDS:
        devices.update(await database[kind].distinct("device_id"))
    result["devices"] = sorted(devices)
    return result


@app.get("/api/server", tags=["server"])
async def server_status():
    """Backend health for the dashboard: uptime, database size and recent requests."""
    database = db.database()
    db_ok, storage_mb = True, None
    try:
        info = await database.command("dbstats")
        storage_mb = round((info.get("dataSize", 0) + info.get("indexSize", 0)) / 1024 / 1024, 2)
    except Exception:
        db_ok = False
    return {
        "started_at": iso(STARTED_AT),
        "uptime_seconds": int((datetime.now(timezone.utc) - STARTED_AT).total_seconds()),
        "database_ok": db_ok,
        "storage_mb": storage_mb,
        "storage_limit_mb": 512,
        "recent_requests": list(REQUEST_LOG),
    }


@app.get("/health", tags=["server"])
async def health():
    return {"status": "ok"}


# --------------------------------------------------------------------------- #
# Export / download endpoints (for TAs & Tren)
# --------------------------------------------------------------------------- #
CSV_COLUMNS = {
    "sentiments": ["id", "moment_id", "device_id", "recorded_at_utc", "recorded_at_local", "score", "label", "note"],
    "gps": ["id", "moment_id", "device_id", "recorded_at_utc", "recorded_at_local", "lat", "lng", "accuracy"],
    "vlogs": ["id", "moment_id", "device_id", "recorded_at_utc", "recorded_at_local", "filename", "content_type", "size", "duration_ms", "file"],
}


def vlog_zip_name(doc: dict[str, Any]) -> str:
    ext = Path(doc.get("filename") or "").suffix or ".mp4"
    stamp = as_utc(doc["recorded_at"]).astimezone(LOCAL_TZ).strftime("%Y%m%d-%H%M%S")
    return f"vlogs/{stamp}_{doc['_id'][:8]}{ext}"


def rows_for(kind: str, docs: list[dict[str, Any]], base_url: str = "") -> list[dict[str, Any]]:
    rows = []
    for d in docs:
        row = {k: d.get(k) for k in CSV_COLUMNS[kind]}
        row["id"] = d["_id"]
        row["recorded_at_utc"] = iso(d["recorded_at"])
        row["recorded_at_local"] = local_str(d["recorded_at"])
        if kind == "vlogs":
            row["file"] = f"{base_url}/api/vlogs/{d['_id']}/file?download=true" if base_url else vlog_zip_name(d)
        rows.append(row)
    return rows


def to_csv(kind: str, rows: list[dict[str, Any]]) -> str:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=CSV_COLUMNS[kind])
    writer.writeheader()
    writer.writerows(rows)
    return "﻿" + buf.getvalue()  # BOM so Excel opens UTF-8 (Chinese notes) correctly


@app.get("/export/{kind}.csv", tags=["export"])
async def export_csv(kind: str, request: Request, device_id: str | None = None):
    if kind not in KINDS:
        raise HTTPException(404, "Use sentiments, gps or vlogs.")
    base_url = str(request.base_url).rstrip("/")
    body = to_csv(kind, rows_for(kind, await fetch(kind, device_id), base_url))
    return Response(body, media_type="text/csv; charset=utf-8",
                    headers={"Content-Disposition": f'attachment; filename="emogo_{kind}.csv"'})


@app.get("/export/all.json", tags=["export"])
async def export_json(request: Request, device_id: str | None = None):
    base_url = str(request.base_url).rstrip("/")
    payload = {
        "exported_at": iso(datetime.now(timezone.utc)),
        "sentiments": [public(d) for d in await fetch("sentiments", device_id)],
        "gps": [public(d) for d in await fetch("gps", device_id)],
        "vlogs": [public(d) | {"url": f"{base_url}/api/vlogs/{d['_id']}/file"} for d in await fetch("vlogs", device_id)],
    }
    return JSONResponse(payload, headers={"Content-Disposition": 'attachment; filename="emogo_all.json"'})


@app.get("/export/all.zip", tags=["export"])
async def export_zip(device_id: str | None = None):
    """Everything in one file: three CSVs, a JSON copy, and every vlog video."""
    database = db.database()
    docs = {kind: await fetch(kind, device_id) for kind in KINDS}
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for kind in KINDS:
            zf.writestr(f"{kind}.csv", to_csv(kind, rows_for(kind, docs[kind])))
        zf.writestr("all.json", json.dumps({k: [public(d) for d in v] for k, v in docs.items()}, ensure_ascii=False, indent=2))
        for d in docs["vlogs"]:
            blob = await database["vlog_files"].find_one({"_id": d["_id"]})
            if blob:
                zf.writestr(vlog_zip_name(d), bytes(blob["data"]))
    stamp = datetime.now(LOCAL_TZ).strftime("%Y%m%d-%H%M")
    return Response(buf.getvalue(), media_type="application/zip",
                    headers={"Content-Disposition": f'attachment; filename="emogo_export_{stamp}.zip"'})


# --------------------------------------------------------------------------- #
# Admin: clean up test data
# --------------------------------------------------------------------------- #
@app.delete("/api/admin/records", tags=["admin"])
async def delete_records(device_id: str, x_admin_token: str | None = Header(None)):
    """Delete every record from one device (e.g. the fake-data tester). Needs the ADMIN_TOKEN env var."""
    token = os.environ.get("ADMIN_TOKEN")
    if not token or x_admin_token != token:
        raise HTTPException(403, "Admin token missing or wrong.")
    database = db.database()
    deleted = {}
    vlog_ids = [d["_id"] for d in await database["vlogs"].find({"device_id": device_id}).to_list(None)]
    if vlog_ids:
        await database["vlog_files"].delete_many({"_id": {"$in": vlog_ids}})
    for kind in KINDS:
        res = await database[kind].delete_many({"device_id": device_id})
        deleted[kind] = res.deleted_count
    return {"device_id": device_id, "deleted": deleted}


@app.post("/api/admin/convert-vlogs", tags=["admin"])
async def convert_existing_vlogs(x_admin_token: str | None = Header(None)):
    """Make vlogs uploaded before audio conversion existed playable with sound. Needs ADMIN_TOKEN."""
    token = os.environ.get("ADMIN_TOKEN")
    if not token or x_admin_token != token:
        raise HTTPException(403, "Admin token missing or wrong.")
    database = db.database()
    converted_ids = []
    for meta in await database["vlogs"].find({"audio_converted": {"$ne": True}}).to_list(None):
        blob = await database["vlog_files"].find_one({"_id": meta["_id"]})
        if not blob:
            continue
        out = await asyncio.to_thread(make_browser_playable, bytes(blob["data"]), Path(meta.get("filename", "")).suffix.lower())
        if not out:
            continue
        await database["vlog_files"].update_one({"_id": meta["_id"]}, {"$set": {"data": out}})
        await database["vlogs"].update_one(
            {"_id": meta["_id"]},
            {"$set": {"content_type": "video/mp4", "audio_converted": True, "size": len(out),
                      "original_content_type": meta.get("content_type"),
                      "filename": Path(meta.get("filename") or f"{meta['_id']}.mp4").with_suffix(".mp4").name}},
        )
        converted_ids.append(meta["_id"])
    return {"converted": len(converted_ids)}


# --------------------------------------------------------------------------- #
# Dashboard
# --------------------------------------------------------------------------- #
@app.get("/", response_class=HTMLResponse, include_in_schema=False)
@app.get("/dashboard", response_class=HTMLResponse, include_in_schema=False)
async def dashboard():
    return HTMLResponse(DASHBOARD_HTML)
