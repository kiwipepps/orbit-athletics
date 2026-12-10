import sys
import os
import re
import time
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta

# 🟢 BULLETPROOF IMPORT PATHING
# Tells Python to look one folder up to find 'utils'
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from utils.db_utils import upsert_entity, upsert_event, supabase, standardize_event_name, discipline_key, run_combined_events_fix
from utils.wa_fetch import fetch_next_data
from utils.meets import meets_to_scrape, mark_meet

from tqdm import tqdm

# 🟢 SAFETY: prints intended upserts instead of writing to Supabase until verified.
# Defaults to safe (dry) even if unset — a scheduled/nightly run must explicitly set
# SCRAPER_LIVE=1 to write for real. Manual/interactive runs stay safe by default.
DRY_RUN = os.getenv("SCRAPER_LIVE", "") != "1"

# 🟢 PERFORMANCE: upsert_entity/update_entity_details/upsert_event are 3+ sequential
# Supabase round trips per result. With ~1600 results per meet running one at a time,
# a single meet took ~6 minutes purely on network waits. These are I/O-bound HTTP calls,
# not CPU-bound, so a small thread pool gives a large wall-clock win with no change to
# the underlying per-row logic.
WRITE_WORKERS = 5
counter_lock = threading.Lock()

# ==========================================
# 🔧 PART 2: ENTITY DETAILS UPDATER
# ==========================================
# 🟢 Small dedicated retry, separate from process_result's own retry loop.
# A persistent failure here must NOT block upsert_event() from saving the
# athlete's actual result - it only degrades to a blank `details` (still
# meaning "no world ranking on file"), never blocks the real data.
DETAILS_UPDATE_RETRIES = 3

def update_entity_details(entity_id, discipline_clean):
    if not entity_id or not discipline_clean: return
    # Basic key cleaning for DB column compatibility
    disc_key = discipline_key(discipline_clean)
    for attempt in range(DETAILS_UPDATE_RETRIES):
        try:
            res = supabase.table("entities").select("details").eq("id", entity_id).single().execute()
            if not res.data: return
            current_details = res.data.get("details") or {}
            updates = {}
            # Only initialize N/A if missing; do not overwrite existing data
            if f"points_{disc_key}" not in current_details: updates[f"points_{disc_key}"] = "N/A"
            if f"ranking_{disc_key}" not in current_details: updates[f"ranking_{disc_key}"] = "N/A"
            if updates:
                supabase.table("entities").update({"details": {**current_details, **updates}}).eq("id", entity_id).execute()
            return
        except Exception:
            time.sleep(0.3 * (attempt + 1))
    tqdm.write(f"   ⚠️ Could not initialize details for entity {entity_id} ({disc_key}) after {DETAILS_UPDATE_RETRIES} attempts.")

# ==========================================
# 🔧 PART 3: POST-PROCESSING FIX LOGIC
# ==========================================
# 🟢 CONSOLIDATED: run_combined_events_fix() now lives in utils/db_utils.py as the
# single source of truth, shared with audits/fix_combined_events.py.

RESULT_WRITE_RETRIES = 5

def process_result(job):
    """One athlete result -> upsert_entity + update_entity_details + upsert_event.
    Runs inside a thread pool worker; each call is independent (no shared state
    besides the Supabase client). Under WRITE_WORKERS concurrency on Windows,
    the underlying socket layer occasionally throws a transient WinError 10035
    ("non-blocking socket operation could not be completed immediately") —
    upsert_entity swallows that internally and returns None rather than raising,
    so we detect it via a None entity_id and retry the whole (idempotent) job a
    few times before giving up loudly, instead of silently dropping the result."""
    entity_payload = job["entity_payload"]
    last_entity_id = None
    for attempt in range(RESULT_WRITE_RETRIES):
        try:
            entity_id = upsert_entity(entity_payload, discipline=job["clean_disc_name"])
            last_entity_id = entity_id
            if not entity_id:
                time.sleep(0.3 * (attempt + 1))
                continue

            update_entity_details(entity_id, job["clean_disc_name"])
            result_data = {
                "place": job["place"], "mark": job["mark"], "discipline_clean": job["clean_disc_name"],
                "round_label": job["round_label"], "event_name_raw": job["event_name_raw"]
            }
            if job.get("points") is not None:
                result_data["points"] = job["points"]
            upsert_event(entity_id, {
                "meet_name": job["meet_name_text"], "event_name": job["event_name_raw"],
                "event_key": job["event_key"], "date": job["iso_date"], "status": "completed",
                "result_data": result_data
            }, combined_context=job["combined_context"])
            return True
        except Exception:
            time.sleep(0.3 * (attempt + 1))
            continue

    tqdm.write(f"   ❌ Gave up on {entity_payload.get('name')} after {RESULT_WRITE_RETRIES} attempts (entity_id={last_entity_id})")
    return False

# ==========================================
# 🚀 PART 4: MAIN SCRAPER
# ==========================================

def parse_any_date_to_iso(date_str: str) -> str | None:
    if not date_str or not isinstance(date_str, str): return None
    s = date_str.strip().replace("–", "-")
    s = re.sub(r"\s+", " ", s)
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%d-%b-%y", "%d %b %Y", "%d %b %y"):
        try: return datetime.strptime(s.title(), fmt).strftime("%Y-%m-%d")
        except: continue
    return None

def build_event_key(event_name_raw: str, round_label: str, meet_name: str) -> str:
    base = (event_name_raw or "").strip()
    rnd = (round_label or "").strip()
    meet = (meet_name or "").strip()
    key = f"{base}|{rnd}" if rnd else base
    return f"{key}|{meet}"

# 🟢 The "Combined Events" group's per-discipline listings are redundant now -
# WA also publishes a standalone overall event (e.g. "Men's Heptathlon Short
# Track") whose results carry the athlete's real total score/place plus a
# details[] breakdown of every leg's own mark/place/points. Detecting it is
# just a name match; no need to infer the type from gender/indoor guessing.
COMBINED_EVENT_KEYWORDS = ("Heptathlon", "Pentathlon", "Decathlon")

# 🟢 WHICH MEETS: read from the Supabase `meets` table (filled by
# WorldAthleticsEvents.py) instead of the newest CSV + data/scraped_log.txt.
# Window = the same env vars the events scraper uses, capped at today (future meets
# have no results yet):
#   nightly : EVENTS_LOOKBACK_DAYS (default 7) days ago -> today
#   backfill: EVENTS_START_DATE -> EVENTS_END_DATE (set by run_backfill.ps1)
# Meets still 'pending', 'no_results' (results posted late) or 'failed' in that
# window are (re)tried. FORCE_RESCRAPE=1 re-scrapes already-scraped meets too.
FORCE_RESCRAPE = os.getenv("FORCE_RESCRAPE", "") == "1"

_today = datetime.now().date()
window_start = os.getenv("EVENTS_START_DATE") or (
    _today - timedelta(days=int(os.getenv("EVENTS_LOOKBACK_DAYS", "7")))
).isoformat()
window_end = min(os.getenv("EVENTS_END_DATE") or _today.isoformat(), _today.isoformat())

try:
    meets = meets_to_scrape(window_start, window_end, force=FORCE_RESCRAPE)
except Exception as e:
    print(f"❌ Could not read meets from Supabase: {e}")
    sys.exit(1)

print(f"📂 {len(meets)} meets to scrape between {window_start} and {window_end}"
      f"{' (FORCE_RESCRAPE)' if FORCE_RESCRAPE else ''}.")
if not meets:
    print("   Nothing to do - run WorldAthleticsEvents.py first if you expected meets here.")

if DRY_RUN:
    print("🧪 DRY_RUN is on: printing intended upserts instead of writing to Supabase.")

total_entities = 0
total_events = 0

try:
    for meet in tqdm(meets, desc="Scraping Meets", unit="meet"):
        full_url = meet["result_url"]
        iso_date = meet.get("date") or None

        try:
            page_props = fetch_next_data(full_url)
        except Exception as e:
            tqdm.write(f"   ⚠️ Failed to fetch {full_url}: {e}")
            if not DRY_RUN:
                mark_meet(meet, "failed", error=e)
            continue

        cer = page_props.get("calendarEventsResults")
        if not cer:
            tqdm.write(f"   ⚠️ No results data for {full_url}")
            if not DRY_RUN:
                mark_meet(meet, "no_results")
            continue

        competition = cer.get("competition") or {}
        meet_name_text = competition.get("name") or "Unknown Meet"
        if not iso_date:
            iso_date = competition.get("startDate") or datetime.now().strftime("%Y-%m-%d")

        # 🟢 FIX: WA's calendar-results page is paginated by day (?day=1, ?day=2,
        # ...) and the first fetch above only ever returns the default (day 1).
        # For any multi-day meet, every event on day 2+ was silently never
        # scraped - including, for combined events, the entire final-standings
        # event (it's scored last, so it lives on the meet's last day). Fetch
        # every remaining day and merge their eventTitles groups in before
        # processing; one bad day is logged and skipped rather than dropping
        # the whole meet.
        all_title_groups = list(cer.get("eventTitles", []))
        all_days = (cer.get("options") or {}).get("days") or []
        for day_info in all_days:
            day_num = day_info.get("day")
            if not day_num or day_num == 1:
                continue
            try:
                day_props = fetch_next_data(full_url, params={"day": day_num})
                day_cer = day_props.get("calendarEventsResults") or {}
                all_title_groups.extend(day_cer.get("eventTitles", []))
            except Exception as e:
                tqdm.write(f"   ⚠️ Failed to fetch day {day_num} for {full_url}: {e}")

        # 🟢 Collect every result across the whole meet first, then write them
        # concurrently — see WRITE_WORKERS comment above for why.
        jobs = []
        for group_idx, event_title_group in enumerate(all_title_groups):
            events_in_group = event_title_group.get("events", [])
            group_label = (event_title_group.get("eventTitle") or "").strip()
            # Some meets have several groups but leave eventTitle blank on one of
            # them (e.g. an unlabeled section alongside "Invitational Events" /
            # "Seeded" groups) - fixing part 2 above still misses this case since
            # group_label is empty. Fall back to a positional label, but only when
            # there's more than one group - a single blank-titled group (the
            # ordinary/common case) should leave the event_key format unchanged.
            if not group_label and len(all_title_groups) > 1:
                group_label = f"Group {group_idx + 1}"
            # 🟢 The "Combined Events" group's per-discipline listings are now
            # redundant - the standalone overall event below (detected by name)
            # carries the same per-leg data via its details[] array, plus the
            # real total score/place the old heuristic could never produce.
            if event_title_group.get("eventTitle") == "Combined Events":
                continue

            for event in events_in_group:
                event_name_raw = event.get("event", "")
                if event.get("isRelay"):
                    continue

                clean_disc_name = standardize_event_name(event_name_raw)
                gender = "male" if event.get("gender") == "M" else "female"
                c_type = next((kw for kw in COMBINED_EVENT_KEYWORDS if kw in event_name_raw), None)

                races = event.get("races", [])
                for race in races:
                    base_round_label = race.get("race") or ""
                    # 🟢 FIX (part 1): some meets (mass-participation/club style) run the
                    # same event as several separate physical heats, but WA's JSON labels
                    # every single one "Final" - with no disambiguation, all heats collapsed
                    # onto the same event_key and looked like duplicate 1st-place finishers.
                    # raceNumber IS reliably unique per physical heat within one event object.
                    if len(races) > 1:
                        race_num = race.get("raceNumber")
                        race_label = f"{base_round_label} #{race_num}".strip() if base_round_label else f"Race {race_num}"
                    else:
                        race_label = base_round_label
                    # 🟢 FIX (part 2): a second, distinct variant of the same bug - some
                    # meets (e.g. large college meets with many sections) instead split one
                    # event into *separate top-level event objects* - "Women's 5000 Metres"
                    # appearing 6 times, each with exactly 1 race and raceNumber=1, scattered
                    # across different eventTitle groups ("Section 4", "Section 5", ...).
                    # eventId/raceId are identical across all of them - only the enclosing
                    # group's label actually distinguishes them, so fold it in whenever present.
                    if group_label:
                        round_label = f"{group_label} - {race_label}" if race_label else group_label
                    else:
                        round_label = race_label
                    event_key = build_event_key(event_name_raw, round_label, meet_name_text)

                    for result in race.get("results", []):
                        try:
                            competitor = result.get("competitor") or {}
                            place = (result.get("place") or "").strip()
                            name = (competitor.get("name") or "").strip()
                            if not name: continue
                            nationality = result.get("nationality") or ""
                            mark = result.get("mark") or ""
                            dob = parse_any_date_to_iso(competitor.get("birthDate") or "")
                            # 🟢 STABLE ID: World Athletics' own urlSlug (e.g.
                            # "switzerland/simon-ehammer-14730721") is globally unique per
                            # athlete and far more reliable than guessing a slug from
                            # name+nationality text. iaafId is null for some younger/newer
                            # athletes, but urlSlug was present on every result inspected.
                            external_id = competitor.get("urlSlug") or None

                            entity_payload = {
                                "name": name, "nationality": nationality, "gender": gender,
                                "category": "Sport", "dob": dob, "external_id": external_id,
                            }

                            if DRY_RUN:
                                total_entities += 1
                                total_events += 1
                                if total_events <= 20:
                                    tqdm.write(
                                        f"   [DRY RUN] {name} ({nationality}) | {clean_disc_name} | "
                                        f"{round_label or 'N/A'} | place={place} mark={mark} dob={dob} "
                                        f"external_id={external_id} combined_type={c_type}"
                                    )
                                if c_type:
                                    for leg in (result.get("details") or []):
                                        total_events += 1
                                        if total_events <= 20:
                                            tqdm.write(
                                                f"      [DRY RUN LEG] {leg.get('event')} | "
                                                f"place={leg.get('placeInRace')} mark={leg.get('mark')} "
                                                f"points={leg.get('points')}"
                                            )
                                continue

                            if c_type:
                                # 🟢 This result IS the overall combined-events standing -
                                # its own place/mark are the real total score, and its
                                # details[] array gives every leg's own place/mark/points.
                                # Build the summary card plus one child job per leg, and
                                # skip the generic single-job append below.
                                jobs.append({
                                    "entity_payload": entity_payload,
                                    "clean_disc_name": c_type,
                                    "meet_name_text": meet_name_text,
                                    "event_name_raw": event_name_raw,
                                    "event_key": event_key,
                                    "iso_date": iso_date,
                                    "place": place,
                                    "mark": mark,
                                    "round_label": "Final",
                                    "combined_context": {"type": c_type, "is_child": False},
                                })
                                for leg in (result.get("details") or []):
                                    leg_event_name = leg.get("event", "")
                                    if not leg_event_name:
                                        continue
                                    leg_place_num = leg.get("placeInRace")
                                    leg_key = build_event_key(leg_event_name, f"{c_type} Leg", meet_name_text)
                                    jobs.append({
                                        "entity_payload": entity_payload,
                                        "clean_disc_name": standardize_event_name(leg_event_name),
                                        "meet_name_text": meet_name_text,
                                        "event_name_raw": leg_event_name,
                                        "event_key": leg_key,
                                        "iso_date": iso_date,
                                        "place": f"{leg_place_num}." if leg_place_num else "",
                                        "mark": leg.get("mark") or "",
                                        "round_label": f"{c_type} Leg",
                                        "combined_context": {"type": c_type, "is_child": True},
                                        "points": leg.get("points"),
                                    })
                                continue

                            jobs.append({
                                "entity_payload": entity_payload,
                                "clean_disc_name": clean_disc_name,
                                "meet_name_text": meet_name_text,
                                "event_name_raw": event_name_raw,
                                "event_key": event_key,
                                "iso_date": iso_date,
                                "place": place,
                                "mark": mark,
                                "round_label": round_label,
                                "combined_context": None,
                            })
                        except Exception:
                            continue

        meet_saved = 0
        if jobs:
            with ThreadPoolExecutor(max_workers=WRITE_WORKERS) as executor:
                futures = [executor.submit(process_result, job) for job in jobs]
                for future in as_completed(futures):
                    if future.result():
                        meet_saved += 1
                        with counter_lock:
                            total_entities += 1
                            total_events += 1

        if not DRY_RUN:
            mark_meet(meet, "scraped", results_count=meet_saved, title=competition.get("name"))

except KeyboardInterrupt:
    tqdm.write("\n🛑 Stopped by user.")
except Exception as e:
    tqdm.write(f"\n❌ Critical Error: {e}")
finally:
    print(f"\n✅ Done. {total_events} results processed.")
    if not DRY_RUN:
        run_combined_events_fix()
    else:
        print("🧪 DRY_RUN was on — Supabase was not touched, run_combined_events_fix() skipped.")
