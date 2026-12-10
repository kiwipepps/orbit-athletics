r"""One-off: load the old file-based pipeline state into the Supabase `meets` table.

  - every meet in data/world_athletics_events_*.csv  -> meets (metadata)
  - every URL in data/scraped_log.txt                -> scrape_status = 'scraped'
  - scraped meets missing from the CSVs get their name/date fetched from WA

Safe to re-run: upserts on wa_id and never downgrades a 'scraped' meet.

    py -3.13 audits\import_meets_from_files.py          # preview, writes nothing
    py -3.13 audits\import_meets_from_files.py --live   # write to Supabase
"""
import glob
import os
import sys

import pandas as pd

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from utils.db_utils import supabase
from utils.meets import meet_row, result_url, upsert_meets, wa_id_from_url
from utils.wa_fetch import fetch_next_data

LIVE = "--live" in sys.argv
DATA_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "data"))


def load_csv_meets():
    rows = {}
    files = sorted(glob.glob(os.path.join(DATA_DIR, "world_athletics_events_*.csv")))
    for path in files:  # later files win for meets listed in several
        df = pd.read_csv(path, encoding="utf-8-sig", dtype=str)
        for rec in df.to_dict("records"):
            wa_id = wa_id_from_url(rec.get("Result Link"))
            if not wa_id:
                continue
            rows[wa_id] = meet_row(
                wa_id, rec.get("Event Name"), rec.get("Start Date"), rec.get("End Date"),
                rec.get("Raw Date"), rec.get("Venue"), rec.get("Country"),
                rec.get("Discipline"), rec.get("Competition Group"),
            )
        print(f"  {os.path.basename(path)}: {len(df)} rows")
    return rows


def load_scraped_ids():
    path = os.path.join(DATA_DIR, "scraped_log.txt")
    if not os.path.exists(path):
        return set()
    with open(path, encoding="utf-8") as f:
        return {i for i in (wa_id_from_url(line) for line in f) if i}


def fetch_missing(wa_id):
    """Name/date for a scraped meet that is in no CSV, from its results page."""
    try:
        cer = fetch_next_data(result_url(wa_id)).get("calendarEventsResults") or {}
        comp = cer.get("competition") or {}
        return meet_row(wa_id, comp.get("name"), comp.get("startDate"), comp.get("endDate"),
                        None, comp.get("venue"), None, None, None)
    except Exception as e:
        print(f"  could not fetch {wa_id}: {e}")
        return meet_row(wa_id, None, None, None, None, None, None, None, None)


def main():
    print(f"{'LIVE' if LIVE else 'PREVIEW (add --live to write)'} - reading {DATA_DIR}")
    meets = load_csv_meets()
    scraped = load_scraped_ids()
    missing = sorted(scraped - set(meets))
    print(f"\n{len(meets)} unique meets in CSVs, {len(scraped)} scraped meets in log, "
          f"{len(missing)} scraped meets not in any CSV (will fetch name/date).")
    if not LIVE:
        print("\nPreview only - nothing written.")
        return

    for n, wa_id in enumerate(missing, 1):
        meets[wa_id] = fetch_missing(wa_id)
        if n % 20 == 0:
            print(f"  fetched {n}/{len(missing)}")

    print(f"\nUpserting {upsert_meets(meets.values())} meets...")
    ids = sorted(scraped)
    for i in range(0, len(ids), 200):
        supabase.table("meets").update(
            {"scrape_status": "scraped", "scrape_attempts": 1, "last_error": None}
        ).in_("wa_id", ids[i:i + 200]).execute()
    print(f"Marked {len(ids)} meets as scraped.")

    res = supabase.table("meets").select("wa_id", count="exact").limit(1).execute()
    print(f"\nDone. meets table now holds {res.count} meets.")


if __name__ == "__main__":
    main()
