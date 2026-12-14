"""Compressed raw copies of meet results pages, in the private Supabase Storage
bucket `raw-meets` (one <wa_id>.json.gz per meet, overwritten on re-scrape).

Lets a meet be rebuilt after a parser fix without hitting World Athletics again
(scrapers/rebuild_from_raw.py). Kept for RAW_KEEP_DAYS (default 60) to stay
inside the free-tier storage limit; prune_raw() runs at the end of each live
results run.
"""
import gzip
import json
import os
from datetime import datetime, timedelta, timezone

from utils.db_utils import supabase

BUCKET = "raw-meets"
KEEP_DAYS = int(os.getenv("RAW_KEEP_DAYS", "60"))


def _path(wa_id):
    return f"{int(wa_id)}.json.gz"


def save_raw(wa_id, day_cers):
    """Store the calendarEventsResults of every meet day. Returns compressed bytes."""
    doc = {"wa_id": int(wa_id), "fetched_at": datetime.now(timezone.utc).isoformat(), "days": day_cers}
    data = gzip.compress(json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode("utf-8"), 6)
    store = supabase.storage.from_(BUCKET)
    opts = {"content-type": "application/gzip"}
    try:
        store.upload(_path(wa_id), data, opts)
    except Exception:
        store.update(_path(wa_id), data, opts)  # already there: overwrite
    return len(data)


def load_raw(wa_id):
    data = supabase.storage.from_(BUCKET).download(_path(wa_id))
    return json.loads(gzip.decompress(data).decode("utf-8"))


def list_raw():
    out, offset = [], 0
    while True:
        page = supabase.storage.from_(BUCKET).list("", {"limit": 1000, "offset": offset}) or []
        out.extend(f for f in page if f.get("id") and f.get("name", "").endswith(".json.gz"))
        if len(page) < 1000:
            return out
        offset += 1000


def prune_raw(keep_days=KEEP_DAYS):
    cutoff = datetime.now(timezone.utc) - timedelta(days=keep_days)
    old = []
    for f in list_raw():
        stamp = f.get("updated_at") or f.get("created_at")
        try:
            when = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
        except Exception:
            continue
        if when < cutoff:
            old.append(f["name"])
    for i in range(0, len(old), 100):
        supabase.storage.from_(BUCKET).remove(old[i:i + 100])
    return len(old)
