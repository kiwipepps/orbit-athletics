import os
import sys
from datetime import datetime, timedelta

# 🟢 BULLETPROOF IMPORT PATHING
# Tells Python to look one folder up to find 'utils'
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from utils.wa_fetch import get_json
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

PAGE_LIMIT = 50  # the new site's page size

# 🟢 NEW SITE (Dec 2026): the calendar loads from a plain JSON address,
#   /en/api/competitions?toggle=results|upcoming&today=…&top=50&skip=…&from=…&to=…
# -> {"count": N, "documents": [{Id, Name, ISOStartDate, ISOEndDate, HasResults,
#     Venue{DisplayName, CountryCode}, CompetitionDisciplineCategories[{Label}],
#     CompetitionGroups[...], RankingCategory{Label}}]}
# "results" covers past meets and "upcoming" future ones, so both are read for
# the window and merged by meet id.


def _labels(items):
    out = []
    for item in items or []:
        if isinstance(item, dict):
            label = item.get("Label") or item.get("Name")
        else:
            label = str(item)
        if label:
            out.append(label)
    return ", ".join(out)


def _raw_date(start, end):
    """Old-style display date, e.g. '24 JUL 2026' or '24–26 JUL 2026'."""
    try:
        s = datetime.strptime(start[:10], "%Y-%m-%d")
        e = datetime.strptime((end or start)[:10], "%Y-%m-%d")
    except (TypeError, ValueError):
        return start or ""
    if s.date() == e.date():
        return s.strftime("%d %b %Y").upper()
    if (s.year, s.month) == (e.year, e.month):
        return f"{s.day:02d}–{e.strftime('%d %b %Y').upper()}"
    return f"{s.strftime('%d %b').upper()} – {e.strftime('%d %b %Y').upper()}"


def fetch_window(toggle):
    docs, skip, total = [], 0, None
    while total is None or skip < total:
        data = get_json("/api/competitions", params={
            "toggle": toggle, "today": today.isoformat(), "top": PAGE_LIMIT,
            "skip": skip, "from": start_date, "to": end_date,
        })
        page = data.get("documents") or []
        total = data.get("count") or 0
        print(f"📄 {toggle}: {skip}-{skip + len(page)} of {total}")
        if not page:
            break
        docs.extend(page)
        skip += PAGE_LIMIT
    return docs


def main():
    # 🟢 Meets go straight into the Supabase `meets` table (upsert on wa_id).
    # Only metadata is written - a meet's scrape_status is never reset, so
    # re-running the same window is harmless. WorldAthleticsResults.py reads from there.
    print(f"📅 Window {start_date} -> {end_date}")
    if DRY_RUN:
        print("🧪 DRY_RUN is on: listing meets instead of writing to Supabase.")

    by_id = {}
    for toggle in ("results", "upcoming"):
        for doc in fetch_window(toggle):
            if doc.get("Id"):
                by_id[str(doc["Id"])] = doc

    rows = []
    for doc in by_id.values():
        venue = doc.get("Venue") or {}
        start, end = doc.get("ISOStartDate") or "", doc.get("ISOEndDate") or ""
        if start[:10] < start_date or start[:10] > end_date:
            continue
        rows.append(meet_row(
            doc["Id"],
            doc.get("Name", ""),
            start,
            end,
            _raw_date(start, end),
            venue.get("DisplayName") or venue.get("Name") or "",
            venue.get("CountryCode") or "",
            _labels(doc.get("CompetitionDisciplineCategories")),
            _labels(doc.get("CompetitionGroups")),
        ))

    if DRY_RUN:
        for r in sorted(rows, key=lambda r: (r["date"] or ""))[:10]:
            print(f"   [DRY RUN] {r['wa_id']} | {r['date']} | {r['title']} | {r['venue']}")
        print(f"\n✅ {len(rows)} meets found - nothing written (dry run).")
        return

    written = upsert_meets(rows)
    print(f"\n✅ Upserted {written} meets into Supabase `meets`.")


if __name__ == "__main__":
    main()
