import os
import re
import sys
from datetime import datetime, timedelta

# 🟢 BULLETPROOF IMPORT PATHING
# Tells Python to look one folder up to find 'utils'
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from utils.wa_fetch import BASE_URL, fetch_next_data
from utils.meets import meet_row, upsert_meets

# 🟢 SAFETY: same convention as the other scrapers - prints instead of writing to
# Supabase unless SCRAPER_LIVE=1 (run_nightly.ps1 / run_backfill.ps1 set it).
DRY_RUN = os.getenv("SCRAPER_LIVE", "") != "1"

# --- Date range ---
# 🟢 ROLLING WINDOW for unattended/nightly runs: defaults to "N days ago" through
# "M days from now" relative to today, so no manual edit is needed each run.
# - EVENTS_LOOKBACK_DAYS catches meets whose results get posted a few days late.
# - EVENTS_LOOKAHEAD_DAYS keeps the upcoming-events calendar populated.
# Set EVENTS_START_DATE / EVENTS_END_DATE (YYYY-MM-DD) to pin an exact range instead
# (e.g. for a one-off historical backfill) — those take precedence when set.
EVENTS_LOOKBACK_DAYS = int(os.getenv("EVENTS_LOOKBACK_DAYS", "7"))
EVENTS_LOOKAHEAD_DAYS = int(os.getenv("EVENTS_LOOKAHEAD_DAYS", "60"))

today = datetime.now().date()
start_date = os.getenv("EVENTS_START_DATE") or (today - timedelta(days=EVENTS_LOOKBACK_DAYS)).isoformat()
end_date = os.getenv("EVENTS_END_DATE") or (today + timedelta(days=EVENTS_LOOKAHEAD_DAYS)).isoformat()

PAGE_LIMIT = 100

VENUE_COUNTRY_RE = re.compile(r"\(([A-Za-z .]+)\)\s*$")


def extract_country(venue: str) -> str:
    if not venue:
        return ""
    m = VENUE_COUNTRY_RE.search(venue)
    return m.group(1).strip() if m else ""


def fetch_events_page(offset: int):
    params = {
        "isSearchReset": "true",
        "startDate": start_date,
        "endDate": end_date,
        "offset": offset,
        "limit": PAGE_LIMIT,
    }
    page_props = fetch_next_data(f"{BASE_URL}/competition/calendar-results", params=params)
    return page_props.get("initialEvents", {})


def main():
    # 🟢 Meets go straight into the Supabase `meets` table (upsert on wa_id) instead
    # of a CSV. Only metadata is written - a meet's scrape_status is never reset, so
    # re-running the same window is harmless. WorldAthleticsResults.py reads from there.
    print(f"📅 Window {start_date} -> {end_date}")
    if DRY_RUN:
        print("🧪 DRY_RUN is on: listing meets instead of writing to Supabase.")

    rows = []
    offset = 0
    total_hits = None

    while total_hits is None or offset < total_hits:
        initial_events = fetch_events_page(offset)
        total_hits = initial_events.get("hits", 0)
        results = initial_events.get("results", [])

        print(f"📄 Offset {offset}: {len(results)} events (of {total_hits} total)")

        if not results:
            break

        for event in results:
            if not event.get("id"):
                continue
            venue = event.get("venue") or ""
            rows.append(meet_row(
                event["id"],
                event.get("name", ""),
                event.get("startDate", ""),
                event.get("endDate", ""),
                event.get("dateRange", ""),
                venue,
                extract_country(venue),
                event.get("disciplines", ""),
                event.get("competitionGroup") or "",
            ))

        offset += PAGE_LIMIT

    if DRY_RUN:
        for r in rows[:10]:
            print(f"   [DRY RUN] {r['wa_id']} | {r['date']} | {r['title']} | {r['venue']}")
        print(f"\n✅ {len(rows)} meets found - nothing written (dry run).")
        return

    written = upsert_meets(rows)
    print(f"\n✅ Upserted {written} meets into Supabase `meets`.")


if __name__ == "__main__":
    main()
