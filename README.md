# EmoGo Backend (FastAPI + MongoDB)

Backend for the EmoGo experience-sampling app. It stores **vlogs**, **sentiments** and **GPS coordinates**, and serves a dashboard where you can view and download everything.

| URL | What it is |
|---|---|
| `/` | Dashboard: requirement check, map, mood chart, every moment with its video, backend status |
| `/export/all.zip` | One-click download of everything: 3 CSVs + JSON + every video |
| `/export/{vlogs,sentiments,gps}.csv`, `/export/all.json` | Individual exports |
| `/docs` | Interactive API docs (FastAPI Swagger) |

## API used by the app

Each record carries a client-generated `id` (UUID), so re-sending after a network error **updates instead of duplicating**. Records captured at the same notification share one `moment_id`.

| Method & path | Body |
|---|---|
| `POST /api/sentiments` | JSON `{id, device_id, moment_id, recorded_at, score (1–5), label?, note?}` |
| `POST /api/gps` | JSON `{id, device_id, moment_id, recorded_at, lat, lng, accuracy?}` |
| `POST /api/vlogs` | multipart form: `file`, `id`, `device_id`, `moment_id`, `recorded_at`, `duration_ms?` |
| `POST /api/sync` | JSON `{sentiments: [...], gps: [...]}` — batch upload of an offline queue |
| `GET /api/stats`, `/api/moments`, `/api/{kind}` | Read endpoints (optional `?device_id=`) |
| `DELETE /api/admin/records?device_id=…` | Delete test data; needs header `X-Admin-Token` |

`recorded_at` is an ISO 8601 timestamp, e.g. `new Date().toISOString()`.

## Deploy (MongoDB Atlas + Render)

1. **Atlas**
   - *Database Access* → create a database user with a password.
   - *Network Access* → **Add IP Address → Allow access from anywhere (`0.0.0.0/0`)**. Render's free tier has no fixed IP, so this is required.
   - *Connect → Drivers* → copy the connection string and put the password into it.
2. **GitHub**: push this folder as its own repo (or as a folder inside your EmoGo repo).
3. **Render**: *New → Web Service* → connect the repo, and set
   - Build command: `pip install -r requirements.txt`
   - Start command: `uvicorn app.main:app --host 0.0.0.0 --port $PORT`
   - Environment: `MONGODB_URI` = the Atlas string, `ADMIN_TOKEN` = any secret, `PYTHON_VERSION` = `3.12.8`
   - (Or use *New → Blueprint*; `render.yaml` fills these in, and you only paste `MONGODB_URI`.)
4. Once it's up, open `https://<your-app>.onrender.com/docs` and try the POST endpoints.

The free Render instance sleeps after ~15 min idle; the first request then takes 30–60 s. Open the dashboard once before you record, so the app's upload doesn't time out.

## Test with fake data

```bash
pip install httpx
python scripts/seed_fake.py https://<your-app>.onrender.com
```

This sends 5 fake moments from device `fake-tester`. **Delete them before submitting**:

```bash
curl -X DELETE "https://<your-app>.onrender.com/api/admin/records?device_id=fake-tester" -H "X-Admin-Token: <ADMIN_TOKEN>"
```

## Run locally

```bash
python -m venv .venv && .venv\Scripts\activate      # Windows (macOS/Linux: source .venv/bin/activate)
pip install -r requirements-dev.txt
copy .env.example .env                               # then put your Atlas string in .env
uvicorn app.main:app --reload --env-file .env
pytest                                               # tests use an in-memory fake MongoDB
```

## Storage notes

Videos are stored in MongoDB (collection `vlog_files`), up to 15 MB each. A 1-second clip is usually 0.3–2 MB, so the 512 MB free Atlas tier holds a few hundred clips. The dashboard shows how much space is used.
