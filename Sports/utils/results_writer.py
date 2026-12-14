"""Write one meet's result jobs (from utils/results_parser.py) to Supabase in batches.

Before 2026-12-11 every result cost 3+ sequential round trips (find/create the
athlete, read+write their details, upsert the result). Now, per meet:
  1. athletes already known by World Athletics ID: ONE lookup call (RPC
     entities_by_external_ids) for the whole meet;
  2. athletes not found that way go through the existing upsert_entity()
     (name/country matching, slug rules), threaded - same rules as before;
  3. details stubs + missing dates of birth: ONE call (RPC enrich_entities);
  4. ordinary results: one upsert per 500 rows on (entity_id, event_key);
  5. combined-event results keep the per-row path (they need parent cards),
     one athlete at a time so parent cards aren't created twice.
"""
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

from utils.db_utils import discipline_key, supabase, upsert_entity, upsert_event

LOOKUP_CHUNK = 500
EVENT_CHUNK = 500
ENRICH_CHUNK = 1000
WORKERS = 5
RETRIES = 5


def _athlete_key(p):
    if p.get("external_id"):
        return ("ext", p["external_id"])
    return ("name", p.get("name"), p.get("nationality"), p.get("gender"))


def _with_retries(fn, *args):
    last = None
    for attempt in range(RETRIES):
        try:
            out = fn(*args)
            if out is not None:
                return out
        except Exception as e:
            last = e
        time.sleep(0.3 * (attempt + 1))
    if last:
        raise last
    return None


def _resolve_athletes(jobs, log):
    payloads = {}
    for job in jobs:
        payloads.setdefault(_athlete_key(job["entity_payload"]), job["entity_payload"])

    ids = {}
    ext_ids = [k[1] for k in payloads if k[0] == "ext"]
    for i in range(0, len(ext_ids), LOOKUP_CHUNK):
        rows = _with_retries(lambda chunk: supabase.rpc(
            "entities_by_external_ids", {"ids": chunk}).execute().data or [], ext_ids[i:i + LOOKUP_CHUNK])
        for r in rows or []:
            ids[("ext", r["external_id"])] = r["id"]

    missing = [k for k in payloads if k not in ids]
    if missing:
        with ThreadPoolExecutor(max_workers=WORKERS) as pool:
            futures = {pool.submit(_with_retries, upsert_entity, payloads[k]): k for k in missing}
            for fut in as_completed(futures):
                k = futures[fut]
                try:
                    entity_id = fut.result()
                except Exception as e:
                    entity_id = None
                    log(f"   ❌ Could not save athlete {payloads[k].get('name')}: {e}")
                if entity_id:
                    ids[k] = entity_id
                else:
                    log(f"   ❌ Gave up on athlete {payloads[k].get('name')}")
    return ids, payloads, len(ext_ids) - len([k for k in missing if k[0] == "ext"]), len(missing)


def _enrich(jobs, ids, payloads, log):
    """Initialise points_/ranking_ "N/A" keys per discipline (never overwriting real
    values) and fill missing dates of birth - same effect as the old per-result
    update_entity_details() + upsert_entity() dob backfill."""
    by_entity = {}
    for job in jobs:
        k = _athlete_key(job["entity_payload"])
        if k not in ids or not job.get("clean_disc_name"):
            continue
        entry = by_entity.setdefault(ids[k], {"id": ids[k], "stubs": {}, "dob": payloads[k].get("dob")})
        dk = discipline_key(job["clean_disc_name"])
        entry["stubs"][f"points_{dk}"] = "N/A"
        entry["stubs"][f"ranking_{dk}"] = "N/A"
    items = list(by_entity.values())
    for i in range(0, len(items), ENRICH_CHUNK):
        try:
            _with_retries(lambda chunk: supabase.rpc("enrich_entities", {"p": chunk}).execute().data,
                          items[i:i + ENRICH_CHUNK])
        except Exception as e:
            # Same as before: a details failure never blocks the actual results.
            log(f"   ⚠️ Could not initialise athlete details for {len(items[i:i + ENRICH_CHUNK])} athletes: {e}")


def _result_data(job):
    data = {
        "place": job["place"], "mark": job["mark"], "discipline_clean": job["clean_disc_name"],
        "round_label": job["round_label"], "event_name_raw": job["event_name_raw"],
    }
    if job.get("points") is not None:
        data["points"] = job["points"]
    return data


def _event_row(entity_id, job):
    # Same row upsert_event() builds for a non-combined result.
    return {
        "entity_id": entity_id,
        "title": job["meet_name_text"],
        "start_time": f"{job['iso_date']}T00:00:00Z",
        "category": "Athletics",
        "status": "completed",
        "result": _result_data(job),
        "event_key": job["event_key"],
        "parent_event_id": None,
        "is_parent": False,
    }


def _single_event(entity_id, job):
    upsert_event(entity_id, {
        "meet_name": job["meet_name_text"], "event_name": job["event_name_raw"],
        "event_key": job["event_key"], "date": job["iso_date"], "status": "completed",
        "result_data": _result_data(job),
    }, combined_context=job["combined_context"])
    return True


def write_meet_results(jobs, log=print):
    """Returns (results_saved, stats dict). Identical rows listed twice by WA are
    saved once and counted in stats["duplicates"]."""
    if not jobs:
        return 0, {}
    ids, payloads, known, looked_up = _resolve_athletes(jobs, log)
    _enrich(jobs, ids, payloads, log)

    plain, combined = [], {}
    for job in jobs:
        k = _athlete_key(job["entity_payload"])
        if k not in ids:
            continue
        if job["combined_context"]:
            combined.setdefault(k, []).append(job)
        else:
            plain.append((ids[k], job))

    saved = 0
    rows = {}
    for entity_id, job in plain:  # one row per (athlete, key) - last wins
        rows[(entity_id, job["event_key"])] = (entity_id, job)
    duplicates = len(plain) - len(rows)
    plain = list(rows.values())
    for i in range(0, len(plain), EVENT_CHUNK):
        chunk = plain[i:i + EVENT_CHUNK]
        try:
            _with_retries(lambda c: supabase.table("events").upsert(
                [_event_row(eid, j) for eid, j in c], on_conflict="entity_id,event_key",
                returning="minimal").execute() or True, chunk)
            saved += len(chunk)
        except Exception as e:
            log(f"   ⚠️ Batch of {len(chunk)} results failed ({e}); saving them one by one.")
            for eid, j in chunk:
                try:
                    _single_event(eid, j)
                    saved += 1
                except Exception as e2:
                    log(f"   ❌ {j['entity_payload'].get('name')} {j['event_key']}: {e2}")

    def _combined_group(k):
        n = 0
        for job in combined[k]:  # summary card comes before its legs
            try:
                _with_retries(_single_event, ids[k], job)
                n += 1
            except Exception as e:
                log(f"   ❌ {job['entity_payload'].get('name')} {job['event_key']}: {e}")
        return n

    if combined:
        with ThreadPoolExecutor(max_workers=WORKERS) as pool:
            for fut in as_completed([pool.submit(_combined_group, k) for k in combined]):
                saved += fut.result()

    return saved, {"athletes_known": known, "athletes_looked_up": looked_up,
                   "results": len(jobs), "duplicates": duplicates, "combined_athletes": len(combined)}
