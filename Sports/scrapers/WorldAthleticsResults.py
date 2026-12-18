r"""Scrape results for World Athletics meets that the `meets` table says still need them.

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
from utils.wa_fetch import NEW_BASE, SiteChanged, call_action, fetch_page_object

# 🟢 SAFETY: prints intended writes instead of touching Supabase unless SCRAPER_LIVE=1.
DRY_RUN = os.getenv("SCRAPER_LIVE", "") != "1"
FORCE_RESCRAPE = os.getenv("FORCE_RESCRAPE", "") == "1"
SAVE_RAW = os.getenv("SAVE_RAW", "1") == "1"
# Optional: only meets whose WA category contains this text, e.g. "Diamond League".
MEET_CATEGORY = (os.getenv("MEET_CATEGORY") or "").strip() or None
SITE_CHANGED_LIMIT = 5

_today = datetime.now().date()
window_start = os.getenv("EVENTS_START_DATE") or (
    _today - timedelta(days=int(os.getenv("EVENTS_LOOKBACK_DAYS", "7")))
).isoformat()
window_end = min(os.getenv("EVENTS_END_DATE") or _today.isoformat(), _today.isoformat())


def results_page(wa_id):
    return f"{NEW_BASE}/competitions/calendar-results/results/{wa_id}"


def fetch_meet_days(wa_id):
    """One results view per meet day (new site, Dec 2026). The page download
    holds its default day; the other days come from the page's own
    getCompetitionResultsView action, exactly as when a visitor picks a day.
    Returns None when nothing is posted yet. One bad extra day is skipped."""
    url = results_page(wa_id)
    first = fetch_page_object(url, "initialView")
    views = {str(first.get("selectedDay")): first}
    for opt in first.get("dayOptions") or []:
        day = str(opt.get("value"))
        if day in views:
            continue
        try:
            view = call_action(url, "getCompetitionResultsView", [int(wa_id), int(day)])
            if view:
                views[day] = view
        except Exception as e:
            tqdm.write(f"   ⚠️ Failed to fetch day {day} of meet {wa_id}: {e}")
    order = [str(o.get("value")) for o in (first.get("dayOptions") or [])] or list(views)
    days = [views[d] for d in order if d in views]
    if not any(v.get("groups") for v in days):
        return None
    return days


def main():
    try:
        meets = meets_to_scrape(window_start, window_end, force=FORCE_RESCRAPE, category=MEET_CATEGORY)
    except Exception as e:
        print(f"❌ Could not read meets from Supabase: {e}")
        sys.exit(1)

    print(f"📂 {len(meets)} meets to scrape between {window_start} and {window_end}"
          f"{f' in category {MEET_CATEGORY!r}' if MEET_CATEGORY else ''}"
          f"{' (FORCE_RESCRAPE)' if FORCE_RESCRAPE else ''}.")
    if MEET_CATEGORY:
        for m in meets:
            print(f"   - {m['date']}  {m['title']}  ({m['wa_id']})")
    if DRY_RUN:
        print("🧪 DRY_RUN is on: printing intended writes instead of touching Supabase.")

    totals = {"results": 0, "saved": 0, "duplicates": 0, "no_results_yet": 0, "failed": 0, "raw_bytes": 0, "raw_meets": 0}
    shown = 0
    site_changed = 0  # consecutive meets whose page data could not be read
    try:
        for meet in tqdm(meets, desc="Scraping Meets", unit="meet"):
            url = results_page(meet["wa_id"])
            try:
                days = fetch_meet_days(meet["wa_id"])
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
                if isinstance(e, SiteChanged):
                    site_changed += 1
                    if site_changed >= SITE_CHANGED_LIMIT:
                        tqdm.write(f"\n🛑 {site_changed} meets in a row had no readable page data - World "
                                   "Athletics has probably changed its site again. Stopping this run; "
                                   "the scraper needs updating (see NIGHTLY_RUNBOOK.md).")
                        break
                continue
            site_changed = 0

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
