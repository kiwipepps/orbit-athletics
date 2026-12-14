"""Scrape results for World Athletics meets that the `meets` table says still need them.

Per meet: fetch every day of its results page -> save a compressed raw copy
(utils/raw_store.py, 60 days) -> turn it into result rows (utils/results_parser.py)
-> write them in batches (utils/results_writer.py) -> record the outcome in `meets`.

    py -3.13 scrapers\WorldAthleticsResults.py      # preview (default): prints, writes nothing
    $env:SCRAPER_LIVE = "1"                         # then run it again to write for real

Window (same env vars as WorldAthleticsEvents.py, capped at today):
    nightly : EVENTS_LOOKBACK_DAYS (default 7) days ago -> today
    backfill: EVENTS_START_DATE -> EVENTS_END_DATE (set by run_backfill.ps1)
Meets still 'pending', 'no_results' or 'failed' in the window are (re)tried.
FORCE_RESCRAPE=1 re-scrapes already-scraped meets too.
"""
import os
import sys
from datetime import datetime, timedelta

import requests
from tqdm import tqdm

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from utils.db_utils import run_combined_events_fix
from utils.meets import mark_meet, meets_to_scrape
from utils.raw_store import prune_raw, save_raw
from utils.results_parser import build_jobs, describe_job, meet_info
from utils.results_writer import write_meet_results
from utils.wa_fetch import fetch_next_data

# 🟢 SAFETY: prints intended writes instead of touching Supabase unless SCRAPER_LIVE=1.
DRY_RUN = os.getenv("SCRAPER_LIVE", "") != "1"
FORCE_RESCRAPE = os.getenv("FORCE_RESCRAPE", "") == "1"
SAVE_RAW = os.getenv("SAVE_RAW", "1") == "1"

_today = datetime.now().date()
window_start = os.getenv("EVENTS_START_DATE") or (
    _today - timedelta(days=int(os.getenv("EVENTS_LOOKBACK_DAYS", "7")))
).isoformat()
window_end = min(os.getenv("EVENTS_END_DATE") or _today.isoformat(), _today.isoformat())


def fetch_meet_days(url):
    """calendarEventsResults for every day of a meet. WA paginates results by day
    (?day=2, ...) and the plain URL only returns day 1 - for combined events the
    final standings live on the last day. One bad extra day is skipped, not fatal."""
    first = fetch_next_data(url).get("calendarEventsResults")
    if not first:
        return None
    days = [first]
    for day_info in (first.get("options") or {}).get("days") or []:
        day_num = day_info.get("day")
        if not day_num or day_num == 1:
            continue
        try:
            days.append(fetch_next_data(url, params={"day": day_num}).get("calendarEventsResults") or {})
        except Exception as e:
            tqdm.write(f"   ⚠️ Failed to fetch day {day_num} for {url}: {e}")
    return days


def main():
    try:
        meets = meets_to_scrape(window_start, window_end, force=FORCE_RESCRAPE)
    except Exception as e:
        print(f"❌ Could not read meets from Supabase: {e}")
        sys.exit(1)

    print(f"📂 {len(meets)} meets to scrape between {window_start} and {window_end}"
          f"{' (FORCE_RESCRAPE)' if FORCE_RESCRAPE else ''}.")
    if DRY_RUN:
        print("🧪 DRY_RUN is on: printing intended writes instead of touching Supabase.")

    totals = {"results": 0, "saved": 0, "duplicates": 0, "no_results_yet": 0, "failed": 0, "raw_bytes": 0, "raw_meets": 0}
    shown = 0
    try:
        for meet in tqdm(meets, desc="Scraping Meets", unit="meet"):
            url = meet["result_url"]
            try:
                days = fetch_meet_days(url)
            except requests.HTTPError as e:
                code = e.response.status_code if e.response is not None else None
                if code and code >= 500:  # WA's answer for "nothing posted yet"
                    totals["no_results_yet"] += 1
                    if not DRY_RUN:
                        mark_meet(meet, "no_results", error=f"HTTP {code}")
                    continue
                tqdm.write(f"   ⚠️ Failed to fetch {url}: {e}")
                totals["failed"] += 1
                if not DRY_RUN:
                    mark_meet(meet, "failed", error=e)
                continue
            except Exception as e:
                tqdm.write(f"   ⚠️ Failed to fetch {url}: {e}")
                totals["failed"] += 1
                if not DRY_RUN:
                    mark_meet(meet, "failed", error=e)
                continue

            if not days:
                totals["no_results_yet"] += 1
                if not DRY_RUN:
                    mark_meet(meet, "no_results")
                continue

            meet_name, iso_date = meet_info(days, meet.get("date"))
            jobs = build_jobs(days, meet_name, iso_date)
            totals["results"] += len(jobs)

            if DRY_RUN:
                for job in jobs[: max(0, 20 - shown)]:
                    tqdm.write(f"   [DRY RUN] {describe_job(job)}")
                shown = min(20, shown + len(jobs))
                continue

            if SAVE_RAW:
                try:
                    totals["raw_bytes"] += save_raw(meet["wa_id"], days)
                    totals["raw_meets"] += 1
                except Exception as e:
                    tqdm.write(f"   ⚠️ Could not save raw copy of {meet['wa_id']}: {e}")

            saved, stats = write_meet_results(jobs, log=tqdm.write)
            totals["saved"] += saved
            totals["duplicates"] += stats.get("duplicates", 0)
            mark_meet(meet, "scraped", results_count=saved, title=meet_name)

    except KeyboardInterrupt:
        tqdm.write("\n🛑 Stopped by user.")
    finally:
        if DRY_RUN:
            print(f"\n✅ Done. {totals['results']} results found - nothing written (dry run).")
        else:
            dup = f" ({totals['duplicates']} duplicate rows merged)" if totals["duplicates"] else ""
            print(f"\n✅ Done. {totals['saved']} of {totals['results'] - totals['duplicates']} results saved{dup}.")
        if totals["no_results_yet"]:
            print(f"   ⏳ {totals['no_results_yet']} meets have no results posted yet - retried next run.")
        if totals["failed"]:
            print(f"   ⚠️ {totals['failed']} meets failed to fetch - see meets.last_error; retried next run.")
        if not DRY_RUN:
            if totals["raw_meets"]:
                print(f"   🗜️ Raw copies: {totals['raw_meets']} meets, {totals['raw_bytes'] / 1_048_576:.1f} MB compressed.")
            try:
                pruned = prune_raw()
                if pruned:
                    print(f"   🧹 Removed {pruned} raw copies older than the keep window.")
            except Exception as e:
                print(f"   ⚠️ Raw copy clean-up failed: {e}")
            run_combined_events_fix()
        else:
            print("🧪 DRY_RUN was on — Supabase was not touched, run_combined_events_fix() skipped.")


if __name__ == "__main__":
    main()
