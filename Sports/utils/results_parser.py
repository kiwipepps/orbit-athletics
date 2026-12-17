"""Turn a World Athletics meet results page (new site: one view per day) into
result "jobs" - one per athlete result - ready to be written to Supabase.

Pure functions, no network or database: used by WorldAthleticsResults.py on a
freshly fetched meet and by rebuild_from_raw.py on a saved raw copy, so both
always produce identical rows. (Logic moved here unchanged from
WorldAthleticsResults.py on 2026-12-11.)
"""
import re
from datetime import datetime

from utils.event_names import standardize_event_name
from utils.wa_ids import wa_athlete_id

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


def meet_info(day_views, fallback_date=None):
    """(meet name, ISO start date) from the first day's view."""
    header = ((day_views[0] or {}).get("header") or {}) if day_views else {}
    name = header.get("name") or "Unknown Meet"
    iso_date = fallback_date or datetime.now().strftime("%Y-%m-%d")
    return name, iso_date[:10]


# ---------------------------------------------------------------------------
# New site (Dec 2026): one "view" per meet day, as returned by the results
# page / getCompetitionResultsView:
#   {header, dayOptions, selectedDay, disciplineOptions[{value,genderCode}],
#    groups[{heading, disciplines[{id, races[{roundLabel, heatNumber,
#    disciplineName, context{isRelay}, rows[{rank, athlete{id, firstName,
#    lastName, nationalityCode, ISOBirthDate, url}, birthDate, result,
#    combinedPoints}]}]}]}]}
# Output rows are formatted like the old scraper's (place "1.", rounds
# "Final" / "Round 1 - Heat #2", "Group N" labels) so re-scraped meets
# update their existing rows instead of duplicating them.
# ---------------------------------------------------------------------------
_COMBINED_GROUP = re.compile(r"^combined events", re.IGNORECASE)


def _title(label):
    return " ".join(w.capitalize() if w.isalpha() else w.title() for w in (label or "").split(" ")).strip()


def _place(rank):
    rank = str(rank or "").strip()
    return f"{rank}." if rank and not rank.endswith(".") else rank


def _dob(row, athlete):
    iso = (athlete.get("ISOBirthDate") or "")[:10]
    shown = str(row.get("birthDate") or "").strip()
    # Year-only birth dates come back as YYYY-01-01 - don't store a fake day.
    if iso and len(shown) == 4 and shown.isdigit() and iso.endswith("-01-01"):
        return None
    return iso or None


def _athlete_payload(row, gender):
    athlete = row.get("athlete") or {}
    name = f"{(athlete.get('firstName') or '').strip()} {(athlete.get('lastName') or '').strip()}".strip(" .")
    if not name:
        return None
    return {
        "name": name,
        "nationality": athlete.get("nationalityCode") or "",
        "gender": gender,
        "category": "Sport",
        "dob": _dob(row, athlete),
        "external_id": wa_athlete_id(athlete.get("id") or athlete.get("url")),
    }


def _gender(code, discipline_name):
    code = (code or "").lower()
    if not code:
        code = "m" if (discipline_name or "").startswith("Men") else "w"
    return "male" if code == "m" else "female"  # same rule as the old scraper


def _combined_type(name):
    return next((kw for kw in COMBINED_EVENT_KEYWORDS if kw in (name or "")), None)


def build_jobs(day_views, meet_name_text, iso_date):
    """day_views: one results view per meet day (see above)."""
    genders = {}
    for view in day_views:
        for opt in (view or {}).get("disciplineOptions") or []:
            genders[str(opt.get("value"))] = opt.get("genderCode")

    groups = [g for view in day_views for g in ((view or {}).get("groups") or [])]
    jobs = []

    # 1. Overall combined-events standings first: they tell us which event
    #    (Decathlon / Heptathlon / ...) each athlete's legs belong to.
    combined_of = {}
    for group in groups:
        if _COMBINED_GROUP.match(group.get("heading") or ""):
            continue
        for disc in group.get("disciplines") or []:
            for race in disc.get("races") or []:
                c_type = _combined_type(race.get("disciplineName"))
                if not c_type or (race.get("context") or {}).get("isRelay"):
                    continue
                event_name_raw = race.get("disciplineName") or ""
                gender = _gender(genders.get(str(disc.get("id"))), event_name_raw)
                for row in race.get("rows") or []:
                    payload = _athlete_payload(row, gender)
                    if not payload:
                        continue
                    combined_of[payload["external_id"]] = c_type
                    jobs.append({
                        "entity_payload": payload,
                        "clean_disc_name": c_type,
                        "meet_name_text": meet_name_text,
                        "event_name_raw": event_name_raw,
                        "event_key": build_event_key(event_name_raw, "Final", meet_name_text),
                        "iso_date": iso_date,
                        "place": _place(row.get("rank")),
                        "mark": row.get("result") or "",
                        "round_label": "Final",
                        "combined_context": {"type": c_type, "is_child": False},
                    })

    # 2. Everything else.
    for group_idx, group in enumerate(groups):
        heading = (group.get("heading") or "").strip()
        is_combined_group = bool(_COMBINED_GROUP.match(heading))
        group_label = heading
        if not group_label and len(groups) > 1:
            group_label = f"Group {group_idx + 1}"

        for disc in group.get("disciplines") or []:
            races = disc.get("races") or []
            for race in races:
                event_name_raw = race.get("disciplineName") or ""
                if (race.get("context") or {}).get("isRelay"):
                    continue
                if not is_combined_group and _combined_type(event_name_raw):
                    continue  # overall standings, done above
                gender = _gender(genders.get(str(disc.get("id"))), event_name_raw)
                clean_disc_name = standardize_event_name(event_name_raw)

                if is_combined_group or (race.get("roundLabel") or "").upper().startswith("COMBINED"):
                    # One leg of a combined event (e.g. the decathlon 100m).
                    for row in race.get("rows") or []:
                        payload = _athlete_payload(row, gender)
                        if not payload:
                            continue
                        c_type = combined_of.get(payload["external_id"]) or (
                            "Decathlon" if gender == "male" else "Heptathlon")
                        job = {
                            "entity_payload": payload,
                            "clean_disc_name": clean_disc_name,
                            "meet_name_text": meet_name_text,
                            "event_name_raw": event_name_raw,
                            "event_key": build_event_key(clean_disc_name, f"{c_type} Leg", meet_name_text),
                            "iso_date": iso_date,
                            "place": _place(row.get("rank")),
                            "mark": row.get("result") or "",
                            "round_label": f"{c_type} Leg",
                            "combined_context": {"type": c_type, "is_child": True},
                        }
                        if row.get("combinedPoints") is not None:
                            job["points"] = row.get("combinedPoints")
                        jobs.append(job)
                    continue

                base_round_label = _title(race.get("roundLabel"))
                heat = race.get("heatNumber")
                if len(races) > 1 and heat is not None:
                    race_label = f"{base_round_label} #{heat}" if base_round_label else f"Race {heat}"
                else:
                    race_label = base_round_label
                if group_label:
                    round_label = f"{group_label} - {race_label}" if race_label else group_label
                else:
                    round_label = race_label
                event_key = build_event_key(event_name_raw, round_label, meet_name_text)

                for row in race.get("rows") or []:
                    payload = _athlete_payload(row, gender)
                    if not payload:
                        continue
                    jobs.append({
                        "entity_payload": payload,
                        "clean_disc_name": clean_disc_name,
                        "meet_name_text": meet_name_text,
                        "event_name_raw": event_name_raw,
                        "event_key": event_key,
                        "iso_date": iso_date,
                        "place": _place(row.get("rank")),
                        "mark": row.get("result") or "",
                        "round_label": round_label,
                        "combined_context": None,
                    })
    return jobs


def describe_job(job):
    p = job["entity_payload"]
    return (f"{p['name']} ({p['nationality']}) | {job['clean_disc_name']} | {job['round_label'] or 'N/A'} | "
            f"place={job['place']} mark={job['mark']} dob={p['dob']} external_id={p['external_id']}")
