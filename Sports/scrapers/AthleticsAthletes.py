import sys
import os
import time
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from tqdm import tqdm

# 🟢 BULLETPROOF IMPORT PATHING
# This tells Python to look one folder up (in the Sports folder) so it can find 'utils'
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from utils.db_utils import upsert_entity, standardize_event_name, discipline_key
from utils.wa_fetch import BASE_URL, fetch_html

# 🟢 SAFETY: prints intended upserts instead of writing to Supabase until verified.
# Defaults to safe (dry) even if unset — a scheduled/nightly run must explicitly set
# SCRAPER_LIVE=1 to write for real. Manual/interactive runs stay safe by default.
DRY_RUN = os.getenv("SCRAPER_LIVE", "") != "1"

PAGES_PER_EVENT = 2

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


def scrape_event_page(gender_label, event_slug, page):
    url = f"{BASE_URL}/world-rankings/{event_slug}/{gender_label}"
    soup = fetch_html(url, params={"page": page} if page > 1 else None)
    return soup.select("table tbody tr")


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

    try:
        for g in genders:
            gender_label = g["label"]
            gender_value = g["gender"]

            for event_slug in tqdm(g["events"], desc=f"Scraping {gender_label.upper()}"):
                clean_event = standardize_event_name(event_slug)
                jobs = []

                for page in range(1, PAGES_PER_EVENT + 1):
                    try:
                        rows = scrape_event_page(gender_label, event_slug, page)
                    except Exception as e:
                        tqdm.write(f"⚠️ Failed to fetch {clean_event} ({gender_label}) page {page}: {e}")
                        break

                    if not rows:
                        tqdm.write(f"⚠️ No rows found for {clean_event} page {page}")
                        break

                    for row in rows:
                        cols = row.find_all("td")
                        if len(cols) < 5:
                            continue
                        try:
                            rank_txt = cols[0].get_text(strip=True)
                            rank = int(rank_txt) if rank_txt.isdigit() else 999
                            name = format_name(cols[1].get_text(strip=True))
                            dob_raw = cols[2].get_text(strip=True)
                            nationality = cols[3].get_text(strip=True)
                            points_txt = cols[4].get_text(strip=True)
                            points = int(points_txt) if points_txt.isdigit() else 0

                            dob = convert_date(dob_raw)

                            # 🟢 STABLE ID: each ranking row carries data-athlete-url,
                            # e.g. "/athletes/jamaica/oblique-seville-14737998" — the same
                            # country/slug shape as the results page's urlSlug, so both
                            # scrapers produce an identical dedupe key.
                            athlete_url = row.get("data-athlete-url") or ""
                            external_id = athlete_url.replace("/athletes/", "").strip("/") or None

                            entity_data = {
                                "name": name,
                                "nationality": nationality,
                                "dob": dob,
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

    except KeyboardInterrupt:
        print("\n🛑 Stopped by user.")
    except Exception as e:
        print(f"\n❌ Critical Error: {e}")
    finally:
        if DRY_RUN:
            print(f"\n🧪 DRY_RUN complete. {total_printed} athlete rows would have been processed.")
        else:
            print(f"\n✅ Sync Complete. {total_synced} athletes processed.")


if __name__ == "__main__":
    main()
