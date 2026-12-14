r"""Rebuild meets' results from their saved raw copies (bucket raw-meets) without
contacting World Athletics - e.g. after fixing a bug in utils/results_parser.py.

    py -3.13 scrapers\rebuild_from_raw.py 7237667 7245680        # preview these meets
    py -3.13 scrapers\rebuild_from_raw.py --all                  # preview every saved meet
    py -3.13 scrapers\rebuild_from_raw.py --all --live           # write for real

Rows are upserted on (athlete, event key), so unchanged results are simply
rewritten; results the new parser no longer produces are NOT deleted.
"""
import os
import sys

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from utils.db_utils import run_combined_events_fix, supabase
from utils.meets import mark_meet
from utils.raw_store import list_raw, load_raw
from utils.results_parser import build_jobs, describe_job, meet_info
from utils.results_writer import write_meet_results

LIVE = "--live" in sys.argv


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    if "--all" in sys.argv:
        wa_ids = sorted(int(f["name"].split(".")[0]) for f in list_raw())
    else:
        wa_ids = [int(a) for a in args]
    if not wa_ids:
        print(__doc__)
        return
    print(f"{'LIVE' if LIVE else 'PREVIEW (add --live to write)'} - {len(wa_ids)} meets")

    total = saved_total = 0
    for wa_id in wa_ids:
        try:
            raw = load_raw(wa_id)
        except Exception as e:
            print(f"   ⚠️ No raw copy for {wa_id}: {e}")
            continue
        meet = (supabase.table("meets").select("wa_id,title,date,scrape_attempts")
                .eq("wa_id", wa_id).execute().data or [{"wa_id": wa_id}])[0]
        name, iso_date = meet_info(raw["days"], meet.get("date"))
        jobs = build_jobs(raw["days"], name, iso_date)
        total += len(jobs)
        print(f"   {wa_id} {name} ({iso_date}): {len(jobs)} results, raw from {raw.get('fetched_at', '?')[:10]}")
        if not LIVE:
            for job in jobs[:3]:
                print(f"      {describe_job(job)}")
            continue
        saved, _ = write_meet_results(jobs)
        saved_total += saved
        if meet.get("title") is not None or meet.get("date"):
            mark_meet(meet, "scraped", results_count=saved, title=name)

    if LIVE:
        print(f"\nDone. {saved_total} of {total} results saved.")
        run_combined_events_fix()
    else:
        print(f"\nPreview only - {total} results would be written.")


if __name__ == "__main__":
    main()
