r"""Shrink athlete photos in Supabase Storage and delete files nothing uses.

  - Every photo referenced by entities.image_url or entity_images.image_url is
    resized in place (same path, so no URLs change) - see utils/images.py.
    Already-small photos are skipped, so this is safe to re-run or resume.
  - Files in the bucket that no record points to are deleted.
  The originals can't be recovered from the bucket afterwards (they can be
  re-downloaded from Wikimedia via entities.image_original_url if ever needed).

    py -3.13 images\shrink_images.py          # preview: counts + size estimate from a sample, writes nothing
    py -3.13 images\shrink_images.py --live   # resize + delete for real
"""
import os
import random
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from utils.db_utils import supabase
from utils.images import needs_shrink, shrink_image

LIVE = "--live" in sys.argv
BUCKET = "entity-images"
PREFIX = "athletes"
URL_MARKER = f"/public/{BUCKET}/"
WORKERS = 3
SAMPLE = 25
MAX_DELETE = 100  # safety limit for deleting unused files


def list_bucket():
    files, offset = {}, 0
    while True:
        page = supabase.storage.from_(BUCKET).list(PREFIX, {"limit": 1000, "offset": offset}) or []
        for f in page:
            name = f.get("name")
            if not name or name == ".emptyFolderPlaceholder" or f.get("id") is None:
                continue
            files[f"{PREFIX}/{name}"] = (f.get("metadata") or {}).get("size") or 0
        if len(page) < 1000:
            return files
        offset += 1000


def referenced_paths():
    refs = set()
    for table in ("entities", "entity_images"):
        start = 0
        while True:
            # Stable order is essential: paging without ORDER BY can skip rows, which
            # would make in-use photos look unused (and get them deleted).
            rows = (supabase.table(table).select("id,image_url").not_.is_("image_url", "null")
                    .order("id").range(start, start + 999).execute().data or [])
            for r in rows:
                url = r.get("image_url") or ""
                if URL_MARKER in url:
                    refs.add(url.split(URL_MARKER, 1)[1].split("?", 1)[0])
            if len(rows) < 1000:
                break
            start += 1000
    return refs


def is_referenced(path):
    url_tail = f"{URL_MARKER}{path}"
    for table in ("entities", "entity_images"):
        rows = supabase.table(table).select("id").like("image_url", f"%{url_tail}").limit(1).execute().data
        if rows:
            return True
    return False


def process(path):
    """process_once with retries - Windows throws transient WinError 10035
    socket errors when several threads talk to Supabase at once."""
    for attempt in range(4):
        try:
            return process_once(path)
        except Exception:
            if attempt == 3:
                raise
            time.sleep(1.5 * (attempt + 1))


def process_once(path):
    """Download, shrink, re-upload. Returns (old_bytes, new_bytes, status)."""
    store = supabase.storage.from_(BUCKET)
    data = store.download(path)
    if not needs_shrink(data):
        return len(data), len(data), "skipped"
    small = shrink_image(data)
    if len(small) >= len(data) * 0.9:
        return len(data), len(data), "skipped"
    if LIVE:
        store.update(path, small, {"content-type": "image/jpeg", "cache-control": "3600"})
    return len(data), len(small), "shrunk"


def mb(n):
    return f"{n / 1_048_576:,.0f} MB"


def main():
    print(f"{'LIVE' if LIVE else 'PREVIEW (add --live to write)'} - bucket {BUCKET}/{PREFIX}")
    files = list_bucket()
    refs = referenced_paths()
    used = sorted(p for p in files if p in refs)
    orphans = sorted(p for p in files if p not in refs)
    print(f"{len(files)} files ({mb(sum(files.values()))}): {len(used)} in use ({mb(sum(files[p] for p in used))}), "
          f"{len(orphans)} unused ({mb(sum(files[p] for p in orphans))}).")

    if not LIVE:
        sample = random.sample(used, min(SAMPLE, len(used)))
        old = new = 0
        for p in sample:
            o, n, _ = process(p)
            old, new = old + o, new + n
        if old:
            ratio = new / old
            print(f"\nSample of {len(sample)} photos: {mb(old)} -> {mb(new)} ({ratio:.0%}).")
            print(f"Estimated storage after shrinking: ~{mb(sum(files[p] for p in used) * ratio)} "
                  f"(from {mb(sum(files.values()))}).")
        print("\nPreview only - nothing written or deleted.")
        return

    # Safety: re-check every "unused" file against the database one by one before
    # deleting, and refuse outright if the count looks wrong.
    confirmed = [p for p in orphans if not is_referenced(p)]
    if len(confirmed) != len(orphans):
        print(f"⚠️ {len(orphans) - len(confirmed)} files looked unused but are referenced - keeping them.")
    if len(confirmed) > MAX_DELETE and "--force-delete" not in sys.argv:
        print(f"❌ {len(confirmed)} files to delete is more than the safety limit ({MAX_DELETE}). "
              f"Nothing deleted. Check the numbers, then re-run with --force-delete if it's right.")
    else:
        for i in range(0, len(confirmed), 100):
            supabase.storage.from_(BUCKET).remove(confirmed[i:i + 100])
        print(f"Deleted {len(confirmed)} unused files.")

    done = shrunk = errors = 0
    old_total = new_total = 0
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        futures = {pool.submit(process, p): p for p in used}
        for fut in as_completed(futures):
            done += 1
            try:
                o, n, status = fut.result()
                old_total, new_total = old_total + o, new_total + n
                shrunk += status == "shrunk"
            except Exception as e:
                errors += 1
                print(f"   ⚠️ {futures[fut]}: {e}")
            if done % 100 == 0:
                print(f"   {done}/{len(used)} checked, {shrunk} shrunk, {mb(old_total)} -> {mb(new_total)}")
    print(f"\nDone. {shrunk} photos shrunk, {errors} errors. In-use photos: {mb(old_total)} -> {mb(new_total)}.")


if __name__ == "__main__":
    main()
