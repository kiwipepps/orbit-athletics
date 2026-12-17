import sys
import os
import time
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from tqdm import tqdm

# 🟢 BULLETPROOF IMPORT PATHING
# This tells Python to look one folder up (in the Sports folder) so it can find 'utils'
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from utils.db_utils import upsert_entity, standardize_event_name, discipline_key, supabase
from utils.wa_fetch import NEW_BASE, call_action
from utils.wa_ids import wa_athlete_id

# 🟢 SAFETY: prints intended upserts instead of writing to Supabase until verified.
# Defaults to safe (dry) even if unset — a scheduled/nightly run must explicitly set
# SCRAPER_LIVE=1 to write for real. Manual/interactive runs stay safe by default.
DRY_RUN = os.getenv("SCRAPER_LIVE", "") != "1"

# Top 100 per event (decided 2026-12-16): the new site serves 50 per page.
PAGES_PER_EVENT = 2
PAGE_SIZE = 50
RANKINGS_PAGE = f"{NEW_BASE}/stats/world-rankings"

# 🟢 PERFORMANCE: see WorldAthleticsResults.py for the full rationale — these are
# I/O-bound Supabase calls, threaded for wall-clock speed. RESULT_WRITE_RETRIES
# guards against the same transient connection errors seen there.
WRITE_WORKERS = 5
RESULT_WRITE_RETRIES = 5


def convert_date(date_str):
    try:
        return datetime.strptime(date_str, "%d %b %Y").strftime("%Y-%m-%d")
    except Exception:
        return None


def format_name(raw_name):
    parts = raw_name.lstrip('. ').strip().split()
    if len(parts) < 2:
        return parts[0].title()
    surname_prefixes = {"de", "van", "von", "da", "del", "di", "la", "le"}
    surname_parts = []
    first_names = []
    for part in reversed(parts):
        if part.lower() in surname_prefixes or len(surname_parts) == 0:
            surname_parts.insert(0, part.upper())
        else:
            first_names.insert(0, part.title())
    return f"{' '.join(first_names)} {' '.join(surname_parts)}"


# --- CONFIG ---
genders = [
    {
        "label": "women", "gender": "female",
        "events": ["100m", "200m", "400m", "800m", "1500m", "5000m", "10000m", "100mh", "400mh", "high-jump", "pole-vault", "long-jump", "triple-jump", "shot-put", "discus-throw", "javelin-throw", "heptathlon"]
    },
    {
        "label": "men", "gender": "male",
        "events": ["100m", "200m", "400m", "800m", "1500m", "5000m", "10000m", "110mh", "400mh", "high-jump", "pole-vault", "long-jump", "triple-jump", "shot-put", "discus-throw", "javelin-throw", "decathlon"]
    }
]


def fetch_rankings_page(gender_code, event_code, page):
    """One page of a world rankings list, via the rankings page's own
    getWorldRankingsData action (new site, Dec 2026) - the same request the page
    makes when a visitor picks an event/gender/page. Returns (items, metadata)."""
    data = call_action(RANKINGS_PAGE, "getWorldRankingsData", [{
        "gender": gender_code, "eventGroupId": event_code, "eventGroupScope": "discipline",
        "areaScope": "world", "regionCode": "", "limitByCountry": "all",
        "date": "", "page": page, "pageSize": PAGE_SIZE,
    }])
    if not data:
        return [], {}
    return data.get("items") or [], data.get("metadata") or {}


def process_athlete(entity_data):
    """upsert_entity for one athlete row, with retry on transient connection errors
    (same WinError 10035 / ConnectionTerminated behavior seen under concurrency in
    WorldAthleticsResults.py). upsert_entity only guards its own SELECT calls
    internally — its INSERT/UPDATE calls can still raise — so this wraps the whole
    call in a try/except per attempt rather than relying on a None return alone."""
    for attempt in range(RESULT_WRITE_RETRIES):
        try:
            entity_id = upsert_entity(entity_data)
            if entity_id:
                return True
        except Exception:
            pass
        time.sleep(0.3 * (attempt + 1))
    tqdm.write(f"   ❌ Gave up on {entity_data.get('name')} after {RESULT_WRITE_RETRIES} attempts")
    return False


def main():
    if DRY_RUN:
        print("🧪 DRY_RUN is on: printing intended upserts instead of writing to Supabase.")

    total_synced = 0
    total_printed = 0
    # 🟢 Stale ranks (2026-12-18): WA numbers seen per discipline key, and which
    # keys were fetched completely (every page, both genders). After the run,
    # athletes holding an old rank for a complete key who aren't in today's
    # lists get "N/A" back (RPC clear_stale_rankings).
    keep = {}
    incomplete = set()
    finished = False

    try:
        for g in genders:
            gender_label = g["label"]
            gender_value = g["gender"]

            for event_slug in tqdm(g["events"], desc=f"Scraping {gender_label.upper()}"):
                clean_event = standardize_event_name(event_slug)
                key = discipline_key(clean_event)
                keep.setdefault(key, set())
                jobs = []

                for page in range(1, PAGES_PER_EVENT + 1):
                    try:
                        items, meta = fetch_rankings_page("m" if gender_value == "male" else "w", event_slug, page)
                    except Exception as e:
                        tqdm.write(f"⚠️ Failed to fetch {clean_event} ({gender_label}) page {page}: {e}")
                        incomplete.add(key)
                        break

                    if not items:
                        tqdm.write(f"⚠️ No rows found for {clean_event} ({gender_label}) page {page}")
                        incomplete.add(key)
                        break

                    for item in items:
                        try:
                            athlete = item.get("athlete") or {}
                            rank = item.get("worldPlace") or 999
                            points = item.get("rankingScore") or 0
                            name = f"{(athlete.get('firstName') or '').strip()} {(athlete.get('lastName') or '').strip()}".strip(" .")
                            if not name:
                                continue
                            nationality = athlete.get("nationalityCode") or ""
                            # "D" = full date known; otherwise only the year is real.
                            dob = (athlete.get("ISOBirthDate") or "")[:10] if athlete.get("birthDateValidity") == "D" else None
                            external_id = wa_athlete_id(athlete.get("id") or athlete.get("url"))
                            if external_id:
                                keep[key].add(external_id)

                            entity_data = {
                                "name": name,
                                "nationality": nationality,
                                "dob": dob or None,
                                "gender": gender_value,
                                "category": "Sport",
                                "subcategory": "Athletics",
                                "external_id": external_id,
                                "details": {
                                    f"ranking_{discipline_key(clean_event)}": rank,
                                    f"points_{discipline_key(clean_event)}": points
                                }
                            }

                            if DRY_RUN:
                                total_printed += 1
                                if total_printed <= 20:
                                    tqdm.write(f"   [DRY RUN] {name} ({nationality}) | {clean_event} | rank={rank} points={points} dob={dob} external_id={external_id}")
                                continue

                            jobs.append(entity_data)
                        except Exception:
                            continue

                if jobs:
                    with ThreadPoolExecutor(max_workers=WRITE_WORKERS) as executor:
                        futures = [executor.submit(process_athlete, job) for job in jobs]
                        for future in as_completed(futures):
                            if future.result():
                                total_synced += 1
                            else:
                                incomplete.add(key)  # don't clear ranks we may not have saved

        finished = True
    except KeyboardInterrupt:
        print("\n🛑 Stopped by user.")
    except Exception as e:
        print(f"\n❌ Critical Error: {e}")
    finally:
        if DRY_RUN:
            print(f"\n🧪 DRY_RUN complete. {total_printed} athlete rows would have been processed.")
        else:
            print(f"\n✅ Sync Complete. {total_synced} athletes processed.")
            if finished:
                cleared = 0
                for key, ids in keep.items():
                    if key in incomplete or not ids:
                        continue
                    try:
                        cleared += supabase.rpc("clear_stale_rankings", {"p_key": key, "p_keep": sorted(ids)}).execute().data or 0
                    except Exception as e:
                        print(f"   ⚠️ Could not clear old {key} ranks: {e}")
                skipped = f" (skipped incomplete: {', '.join(sorted(incomplete))})" if incomplete else ""
                print(f"   🧹 Cleared {cleared} out-of-date ranks{skipped}.")


if __name__ == "__main__":
    main()
