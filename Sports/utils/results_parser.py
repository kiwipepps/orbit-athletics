"""Turn a World Athletics meet results page (calendarEventsResults JSON) into
result "jobs" - one per athlete result - ready to be written to Supabase.

Pure functions, no network or database: used by WorldAthleticsResults.py on a
freshly fetched meet and by rebuild_from_raw.py on a saved raw copy, so both
always produce identical rows. (Logic moved here unchanged from
WorldAthleticsResults.py on 2026-12-11.)
"""
import re
from datetime import datetime

from utils.event_names import standardize_event_name

# 🟢 The "Combined Events" group's per-discipline listings are redundant now -
# WA also publishes a standalone overall event (e.g. "Men's Heptathlon Short
# Track") whose results carry the athlete's real total score/place plus a
# details[] breakdown of every leg's own mark/place/points. Detecting it is
# just a name match; no need to infer the type from gender/indoor guessing.
COMBINED_EVENT_KEYWORDS = ("Heptathlon", "Pentathlon", "Decathlon")


def parse_any_date_to_iso(date_str):
    if not date_str or not isinstance(date_str, str):
        return None
    s = date_str.strip().replace("–", "-")
    s = re.sub(r"\s+", " ", s)
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%d-%b-%y", "%d %b %Y", "%d %b %y"):
        try:
            return datetime.strptime(s.title(), fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


def build_event_key(event_name_raw, round_label, meet_name):
    base = (event_name_raw or "").strip()
    rnd = (round_label or "").strip()
    meet = (meet_name or "").strip()
    key = f"{base}|{rnd}" if rnd else base
    return f"{key}|{meet}"


def meet_info(day_cers, fallback_date=None):
    """(meet name, ISO start date) from the first day's competition block."""
    competition = (day_cers[0] or {}).get("competition") or {} if day_cers else {}
    name = competition.get("name") or "Unknown Meet"
    iso_date = fallback_date or competition.get("startDate") or datetime.now().strftime("%Y-%m-%d")
    return name, iso_date[:10]


def build_jobs(day_cers, meet_name_text, iso_date):
    """day_cers: list of calendarEventsResults dicts, one per meet day."""
    all_title_groups = []
    for cer in day_cers:
        all_title_groups.extend((cer or {}).get("eventTitles", []))

    jobs = []
    for group_idx, event_title_group in enumerate(all_title_groups):
        events_in_group = event_title_group.get("events", [])
        group_label = (event_title_group.get("eventTitle") or "").strip()
        # Some meets have several groups but leave eventTitle blank on one of
        # them - fall back to a positional label, but only when there's more
        # than one group (a single blank-titled group keeps the old key format).
        if not group_label and len(all_title_groups) > 1:
            group_label = f"Group {group_idx + 1}"
        # The "Combined Events" group's per-discipline listings are redundant -
        # the standalone overall event (detected by name) carries the same
        # per-leg data via its details[] array, plus the real total score/place.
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
                # Several physical heats all labelled "Final": raceNumber is
                # unique per heat within one event object, so add it.
                if len(races) > 1:
                    race_num = race.get("raceNumber")
                    race_label = f"{base_round_label} #{race_num}".strip() if base_round_label else f"Race {race_num}"
                else:
                    race_label = base_round_label
                # One event split into separate top-level event objects across
                # groups ("Section 4", "Section 5"...): fold the group label in.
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
                        if not name:
                            continue
                        nationality = result.get("nationality") or ""
                        mark = result.get("mark") or ""
                        dob = parse_any_date_to_iso(competitor.get("birthDate") or "")
                        # World Athletics' own urlSlug is globally unique per athlete.
                        external_id = competitor.get("urlSlug") or None

                        entity_payload = {
                            "name": name, "nationality": nationality, "gender": gender,
                            "category": "Sport", "dob": dob, "external_id": external_id,
                        }

                        if c_type:
                            # The overall combined-events standing: its place/mark are
                            # the total, details[] gives every leg. Summary card plus
                            # one child job per leg.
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
    return jobs


def describe_job(job):
    p = job["entity_payload"]
    return (f"{p['name']} ({p['nationality']}) | {job['clean_disc_name']} | {job['round_label'] or 'N/A'} | "
            f"place={job['place']} mark={job['mark']} dob={p['dob']} external_id={p['external_id']}")
