"""End-to-end API tests against an in-memory MongoDB (mongomock wrapped to look async)."""

from datetime import datetime, timedelta, timezone

import mongomock
import pytest
from fastapi.testclient import TestClient

from app import db
from app.main import app


class AsyncCursor:
    def __init__(self, cur):
        self._cur = cur

    def sort(self, *a, **k):
        self._cur = self._cur.sort(*a, **k)
        return self

    def limit(self, n):
        self._cur = self._cur.limit(n)
        return self

    async def to_list(self, length=None):
        return list(self._cur)


class AsyncCollection:
    def __init__(self, coll):
        self._c = coll

    def find(self, *a, **k):
        return AsyncCursor(self._c.find(*a, **k))

    async def find_one(self, *a, **k):
        return self._c.find_one(*a, **k)

    async def update_one(self, *a, **k):
        return self._c.update_one(*a, **k)

    async def delete_many(self, *a, **k):
        return self._c.delete_many(*a, **k)

    async def count_documents(self, *a, **k):
        return self._c.count_documents(*a, **k)

    async def distinct(self, *a, **k):
        return self._c.distinct(*a, **k)

    async def create_index(self, *a, **k):
        return self._c.create_index(*a, **k)


class AsyncDatabase:
    def __init__(self):
        self._db = mongomock.MongoClient()["emogo_test"]

    def __getitem__(self, name):
        return AsyncCollection(self._db[name])

    async def command(self, name):
        return {"dataSize": 2048, "indexSize": 1024}


@pytest.fixture()
def client():
    db.state.database = AsyncDatabase()
    with TestClient(app) as c:
        yield c
    db.state.database = None


T0 = datetime(2026, 12, 2, 13, 0, tzinfo=timezone.utc)  # 21:00 Taipei


def add_moment(client, i, hours, device="phone-A"):
    t = (T0 + timedelta(hours=hours)).isoformat()
    mid = f"m{i}"
    r1 = client.post("/api/sentiments", json={"id": f"s{i}", "device_id": device, "moment_id": mid, "recorded_at": t, "score": (i % 5) + 1, "note": "好累"})
    r2 = client.post("/api/gps", json={"id": f"g{i}", "device_id": device, "moment_id": mid, "recorded_at": t, "lat": 25.0174 + i / 1000, "lng": 121.5397, "accuracy": 12})
    r3 = client.post("/api/vlogs", data={"id": f"v{i}", "device_id": device, "moment_id": mid, "recorded_at": t, "duration_ms": "1000"},
                     files={"file": (f"clip{i}.mov", b"\x00\x00\x00\x18ftypqt  " + bytes([i]) * 4000, "video/quicktime")})
    assert (r1.status_code, r2.status_code, r3.status_code) == (201, 201, 201), (r1.text, r2.text, r3.text)


def test_requirement_tracking(client):
    add_moment(client, 0, 0)
    add_moment(client, 1, 6)
    s = client.get("/api/stats").json()
    assert s["sentiments"]["count"] == 2 and not s["all_requirements_met"]
    add_moment(client, 2, 12.5)
    s = client.get("/api/stats").json()
    for kind in ("vlogs", "sentiments", "gps"):
        assert s[kind]["count"] == 3
        assert s[kind]["span_hours"] == 12.5
        assert s[kind]["requirement_met"]
    assert s["all_requirements_met"]
    assert s["devices"] == ["phone-A"]


def test_retry_is_idempotent(client):
    add_moment(client, 0, 0)
    add_moment(client, 0, 0)  # same ids re-sent (e.g. app retried after timeout)
    assert len(client.get("/api/sentiments").json()) == 1
    assert len(client.get("/api/vlogs").json()) == 1


def test_validation(client):
    bad = client.post("/api/sentiments", json={"device_id": "x", "recorded_at": T0.isoformat(), "score": 9})
    assert bad.status_code == 422
    bad = client.post("/api/gps", json={"device_id": "x", "recorded_at": T0.isoformat(), "lat": 200, "lng": 0})
    assert bad.status_code == 422
    empty = client.post("/api/vlogs", data={"device_id": "x", "recorded_at": T0.isoformat()}, files={"file": ("a.mp4", b"", "video/mp4")})
    assert empty.status_code == 400


def test_moments_grouping_and_device_filter(client):
    add_moment(client, 0, 0)
    add_moment(client, 1, 3, device="phone-B")
    moments = client.get("/api/moments").json()
    assert [m["moment_id"] for m in moments] == ["m1", "m0"]  # newest first
    assert all(m["sentiment"] and m["gps"] and m["vlog"] for m in moments)
    only_b = client.get("/api/moments?device_id=phone-B").json()
    assert len(only_b) == 1 and only_b[0]["device_id"] == "phone-B"


def test_video_streaming_and_range(client):
    add_moment(client, 3, 0)
    full = client.get("/api/vlogs/v3/file")
    assert full.status_code == 200 and full.headers["content-type"] == "video/mp4"
    part = client.get("/api/vlogs/v3/file", headers={"Range": "bytes=0-99"})
    assert part.status_code == 206 and len(part.content) == 100
    assert part.headers["content-range"] == f"bytes 0-99/{len(full.content)}"
    dl = client.get("/api/vlogs/v3/file?download=true")
    assert dl.headers["content-type"] == "video/quicktime" and "attachment" in dl.headers["content-disposition"]
    assert client.get("/api/vlogs/nope/file").status_code == 404


def test_exports(client):
    import csv, io, zipfile
    add_moment(client, 0, 0)
    add_moment(client, 1, 13)
    rows = list(csv.DictReader(io.StringIO(client.get("/export/sentiments.csv").text.lstrip("﻿"))))
    assert len(rows) == 2 and rows[0]["recorded_at_local"] == "2026-12-02 21:00:00" and rows[0]["note"] == "好累"
    vrows = list(csv.DictReader(io.StringIO(client.get("/export/vlogs.csv").text.lstrip("﻿"))))
    assert vrows[0]["file"].endswith("/api/vlogs/v0/file?download=true")
    data = client.get("/export/all.json").json()
    assert len(data["gps"]) == 2 and data["vlogs"][0]["url"].startswith("http")
    z = zipfile.ZipFile(io.BytesIO(client.get("/export/all.zip").content))
    names = z.namelist()
    assert {"vlogs.csv", "sentiments.csv", "gps.csv", "all.json"} <= set(names)
    assert sum(n.startswith("vlogs/") for n in names) == 2
    assert client.get("/export/nothing.csv").status_code == 404


def test_sync_batch(client):
    t = T0.isoformat()
    r = client.post("/api/sync", json={
        "sentiments": [{"id": "a", "device_id": "d", "recorded_at": t, "score": 3}],
        "gps": [{"id": "b", "device_id": "d", "recorded_at": t, "lat": 1, "lng": 2}],
    })
    assert r.status_code == 201 and r.json()["sentiments"] == 1
    assert client.get("/api/gps").json()[0]["moment_id"] == "b"


def test_admin_delete(client, monkeypatch):
    add_moment(client, 0, 0, device="fake-tester")
    add_moment(client, 1, 0, device="phone-A")
    assert client.delete("/api/admin/records?device_id=fake-tester").status_code == 403
    monkeypatch.setenv("ADMIN_TOKEN", "secret")
    r = client.delete("/api/admin/records?device_id=fake-tester", headers={"X-Admin-Token": "secret"})
    assert r.json()["deleted"] == {"vlogs": 1, "sentiments": 1, "gps": 1}
    assert client.get("/api/stats").json()["devices"] == ["phone-A"]


def test_dashboard_and_server(client):
    page = client.get("/")
    assert page.status_code == 200 and "EmoGo · Data Dashboard" in page.text
    client.get("/health")
    s = client.get("/api/server").json()
    assert s["database_ok"] and s["storage_mb"] == 0.0 or s["storage_mb"] >= 0
    assert any(r["path"] == "/health" for r in s["recent_requests"])
