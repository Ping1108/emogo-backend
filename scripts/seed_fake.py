"""Send fake EmoGo data to a running backend, to test the APIs before the app is wired up.

    python scripts/seed_fake.py http://127.0.0.1:8000
    python scripts/seed_fake.py https://your-app.onrender.com --video sample.mp4

All fake records use device_id "fake-tester". Remove them before submitting:

    curl -X DELETE "https://your-app.onrender.com/api/admin/records?device_id=fake-tester" \
         -H "X-Admin-Token: <your ADMIN_TOKEN>"
"""

import argparse
import random
import uuid
from datetime import datetime, timedelta, timezone

import httpx

NTU = (25.0174, 121.5397)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("base_url")
    parser.add_argument("--moments", type=int, default=5)
    parser.add_argument("--video", help="Optional real video file to upload as every vlog.")
    args = parser.parse_args()

    video = open(args.video, "rb").read() if args.video else b"\x00\x00\x00\x18ftypmp42" + b"\x00" * 2000
    start = datetime.now(timezone.utc) - timedelta(hours=14)
    with httpx.Client(base_url=args.base_url.rstrip("/"), timeout=60) as client:
        for i in range(args.moments):
            moment = str(uuid.uuid4())
            t = (start + timedelta(hours=i * 14 / max(args.moments - 1, 1))).isoformat()
            common = {"device_id": "fake-tester", "moment_id": moment, "recorded_at": t}
            client.post("/api/sentiments", json=common | {"id": str(uuid.uuid4()), "score": random.randint(1, 5), "note": f"fake note {i}"}).raise_for_status()
            client.post("/api/gps", json=common | {"id": str(uuid.uuid4()), "lat": NTU[0] + random.uniform(-0.01, 0.01), "lng": NTU[1] + random.uniform(-0.01, 0.01), "accuracy": 10}).raise_for_status()
            client.post("/api/vlogs", data=common | {"id": str(uuid.uuid4()), "duration_ms": "1000"},
                        files={"file": (f"fake_{i}.mp4", video, "video/mp4")}).raise_for_status()
            print(f"moment {i + 1}/{args.moments} sent ({t})")
        print(client.get("/api/stats").json())


if __name__ == "__main__":
    main()
