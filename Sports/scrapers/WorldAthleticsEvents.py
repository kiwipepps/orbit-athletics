import csv
import os
import re
import sys
from datetime import datetime, timedelta

# 🟢 BULLETPROOF IMPORT PATHING
# Tells Python to look one folder up to find 'utils'
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from utils.wa_fetch import BASE_URL, fetch_next_data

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

# --- Output folder and file ---
# 🟢 BULLETPROOF PATHING: Route output to the "data/" folder one level up
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
output_dir = os.path.abspath(os.path.join(BASE_DIR, "..", "data"))
os.makedirs(output_dir, exist_ok=True)
csv_filename = os.path.join(output_dir, f"world_athletics_events_{start_date}_to_{end_date}.csv")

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
    with open(csv_filename, mode="w", newline="", encoding="utf-8-sig") as csvfile:
        writer = csv.writer(csvfile)
        writer.writerow([
            "Event Name",
            "Raw Date",
            "Start Date",
            "End Date",
            "Venue",
            "Country",
            "Discipline",
            "Competition Group",
            "Result Link",
        ])

        offset = 0
        total_hits = None
        total_written = 0

        while total_hits is None or offset < total_hits:
            initial_events = fetch_events_page(offset)
            total_hits = initial_events.get("hits", 0)
            results = initial_events.get("results", [])

            print(f"📄 Offset {offset}: {len(results)} events (of {total_hits} total)")

            if not results:
                break

            for event in results:
                venue = event.get("venue") or ""
                result_link = f"{BASE_URL}/competition/calendar-results/results/{event['id']}" if event.get("id") else ""

                writer.writerow([
                    event.get("name", ""),
                    event.get("dateRange", ""),
                    event.get("startDate", ""),
                    event.get("endDate", ""),
                    venue,
                    extract_country(venue),
                    event.get("disciplines", ""),
                    event.get("competitionGroup") or "",
                    result_link,
                ])
                total_written += 1

            offset += PAGE_LIMIT

    print(f"\n✅ Saved CSV: {csv_filename} ({total_written} events)")


if __name__ == "__main__":
    main()
