"""Pipeline state for World Athletics meets, kept in the Supabase `meets` table.

Replaces data/scraped_log.txt and the world_athletics_events_*.csv hand-off:
- WorldAthleticsEvents.py upserts every meet in its date window (metadata only,
  never touches scrape_status).
- WorldAthleticsResults.py asks for meets in its window that still need results
  and marks each one scraped / no_results / failed.
Any machine (or a cloud runner) sees the same state, so nothing has to be synced
through git.
"""
import re
from datetime import datetime, timezone

from utils.db_utils import supabase
from utils.wa_fetch import NEW_BASE

RESULTS_PATH = "/competitions/calendar-results/results/"
TO_SCRAPE_STATUSES = ("pending", "no_results", "failed")
BATCH_SIZE = 500
PAGE_SIZE = 1000  # PostgREST default max rows per request

_ID_RE = re.compile(r"/results/(\d+)")
_ISO_RE = re.compile(r"^\d{4}-\d{2}-\d{2}")


def wa_id_from_url(url):
    m = _ID_RE.search(url or "")
    return int(m.group(1)) if m else None


def result_url(wa_id):
    return f"{NEW_BASE}{RESULTS_PATH}{wa_id}"


def iso_date(value):
    """'2026-07-24' or '2026-07-24T00:00:00' -> '2026-07-24'; anything else -> None."""
    value = (value or "").strip() if isinstance(value, str) else ""
    m = _ISO_RE.match(value)
    return m.group(0) if m else None


def _clean(value):
    if value is None:
        return None
    if isinstance(value, float):  # pandas NaN
        return None if value != value else str(value)
    if isinstance(value, (list, tuple)):
        value = ", ".join(str(v) for v in value if v)
    value = str(value).strip()
    return value or None


def meet_row(wa_id, title, start_date, end_date, raw_date, venue, country, disciplines, group):
    """One `meets` row with metadata only. Deliberately has no scrape_* fields, so an
    upsert never resets a meet that has already been scraped."""
    return {
        "wa_id": int(wa_id),
        "title": _clean(title),
        "date": iso_date(_clean(start_date)),
        "end_date": iso_date(_clean(end_date)),
        "raw_date": _clean(raw_date),
        "venue": _clean(venue),
        "country": _clean(country),
        "disciplines": _clean(disciplines),
        "category": _clean(group),
        "result_url": result_url(wa_id),
    }


def upsert_meets(rows):
    """Insert new meets / refresh metadata of known ones, matched on wa_id."""
    rows = list({r["wa_id"]: r for r in rows}.values())  # one row per meet per request
    for i in range(0, len(rows), BATCH_SIZE):
        supabase.table("meets").upsert(
            rows[i:i + BATCH_SIZE], on_conflict="wa_id", returning="minimal"
        ).execute()
    return len(rows)


def meets_to_scrape(start_date, end_date, force=False, category=None):
    """Meets dated within [start_date, end_date] that still need results, oldest first.
    force=True also returns meets already marked scraped.
    category: only meets whose WA category contains this text (case-insensitive),
    e.g. "Diamond League" (also matches "Wanda Diamond League Finals")."""
    out, offset = [], 0
    while True:
        q = (
            supabase.table("meets")
            .select("wa_id,title,date,result_url,scrape_status,scrape_attempts")
            .gte("date", start_date)
            .lte("date", end_date)
        )
        if not force:
            q = q.in_("scrape_status", list(TO_SCRAPE_STATUSES))
        if category:
            q = q.ilike("category", f"%{category}%")
        page = q.order("date").order("wa_id").range(offset, offset + PAGE_SIZE - 1).execute().data or []
        out.extend(page)
        if len(page) < PAGE_SIZE:
            return out
        offset += PAGE_SIZE


def mark_meet(meet, status, results_count=None, error=None, title=None):
    """Record the outcome of one scrape attempt."""
    update = {
        "scrape_status": status,
        "scrape_attempts": (meet.get("scrape_attempts") or 0) + 1,
        "last_scraped_at": datetime.now(timezone.utc).isoformat(),
        "last_error": (str(error)[:500] if error else None),
    }
    if results_count is not None:
        update["results_count"] = results_count
    if title and not meet.get("title"):
        update["title"] = title
    supabase.table("meets").update(update).eq("wa_id", meet["wa_id"]).execute()
