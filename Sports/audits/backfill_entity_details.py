"""
Backfills the `details` N/A stub (points_X / ranking_X) for athletes who have
real results on file (in the `events` table) but are missing the stub for one
or more disciplines - either because update_entity_details() failed silently
during scraping (before its retry fix), or because the entity was created
some other way.

This never overwrites existing values, including real ranking numbers from
the rankings scraper - it only adds a missing "N/A" placeholder, exactly like
update_entity_details() already does per-result during a live scrape. Running
this does not give more athletes a *real* ranking; it just makes "no ranking
on file" reliably present instead of sometimes silently missing.
"""
import sys
import os
import time
import collections
from concurrent.futures import ThreadPoolExecutor, as_completed

# 🟢 BULLETPROOF IMPORT PATHING
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from utils.db_utils import supabase

# 🟢 SAFETY: prints intended updates instead of writing to Supabase until verified.
# Defaults to safe (dry) even if unset - a scheduled run must explicitly set
# SCRAPER_LIVE=1 to write for real. Manual/interactive runs stay safe by default.
DRY_RUN = os.getenv("SCRAPER_LIVE", "") != "1"

WRITE_WORKERS = 5
RETRIES = 3
BATCH_SIZE = 1000


def disc_key_from_clean(discipline_clean):
    return discipline_clean.lower().replace(" ", "").replace("shorttrack", "").replace(",", "")


def fetch_all(table, columns):
    all_rows = []
    start = 0
    while True:
        res = supabase.table(table).select(columns).range(start, start + BATCH_SIZE - 1).execute()
        rows = res.data
        if not rows:
            break
        all_rows.extend(rows)
        start += BATCH_SIZE
    return all_rows


def apply_update(entity_id, updates, current_details):
    for attempt in range(RETRIES):
        try:
            supabase.table("entities").update(
                {"details": {**current_details, **updates}}
            ).eq("id", entity_id).execute()
            return True
        except Exception:
            time.sleep(0.3 * (attempt + 1))
    return False


def build_jobs():
    print("🔍 Loading events to find each athlete's discipline history...")
    events = fetch_all("events", "entity_id,result")

    entity_disciplines = collections.defaultdict(set)
    for e in events:
        result = e.get("result") or {}
        disc = result.get("discipline_clean")
        if disc and e.get("entity_id"):
            entity_disciplines[e["entity_id"]].add(disc)

    print(f"📂 Found {len(entity_disciplines)} athletes with at least one result on file.")

    print("🔍 Loading current entity details...")
    entities = fetch_all("entities", "id,details")
    details_by_id = {e["id"]: (e.get("details") or {}) for e in entities}

    jobs = []
    for entity_id, disciplines in entity_disciplines.items():
        current_details = details_by_id.get(entity_id, {})
        updates = {}
        for disc in disciplines:
            key = disc_key_from_clean(disc)
            if f"points_{key}" not in current_details:
                updates[f"points_{key}"] = "N/A"
            if f"ranking_{key}" not in current_details:
                updates[f"ranking_{key}"] = "N/A"
        if updates:
            jobs.append((entity_id, updates, current_details))

    return jobs


def run():
    jobs = build_jobs()
    print(f"👉 {len(jobs)} athletes are missing at least one details stub.")

    if not jobs:
        print("✅ Nothing to do - every athlete with results already has a details stub for each.")
        return

    if DRY_RUN:
        print("🧪 DRY_RUN is on: printing intended updates instead of writing to Supabase.")
        for entity_id, updates, _ in jobs[:20]:
            print(f"   [DRY RUN] {entity_id}: would add {updates}")
        if len(jobs) > 20:
            print(f"   ... and {len(jobs) - 20} more.")
        print(f"\n✅ Done. {len(jobs)} athletes would be updated.")
        return

    updated = 0
    with ThreadPoolExecutor(max_workers=WRITE_WORKERS) as executor:
        futures = {executor.submit(apply_update, eid, upd, cur): eid for eid, upd, cur in jobs}
        for future in as_completed(futures):
            if future.result():
                updated += 1

    print(f"\n✅ Done. Updated {updated}/{len(jobs)} athletes.")


if __name__ == "__main__":
    run()
