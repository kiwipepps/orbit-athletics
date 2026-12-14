r"""Restore athlete photos whose file is missing from Storage (2026-12-11: the
first version of shrink_images.py wrongly deleted ~279 in-use photos).

For every athlete whose entities.image_url points at a file that no longer
exists in the entity-images bucket, re-download the original from Wikimedia
(entities.image_original_url, else image_source), shrink it (utils/images.py)
and upload it to the SAME path, so the existing URL works again.

    py -3.13 images\restore_missing_photos.py          # preview: list what's missing
    py -3.13 images\restore_missing_photos.py --live   # restore
"""
import os
import sys
import time

import requests

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from utils.db_utils import supabase
from utils.images import shrink_image

LIVE = "--live" in sys.argv
BUCKET = "entity-images"
PREFIX = "athletes"
URL_MARKER = f"/public/{BUCKET}/"
HEADERS = {"User-Agent": "athletics-image-downloader/1.0 (contact: spicysports@gmail.com)"}
SLEEP_S = 1.0


def bucket_files():
    names, offset = set(), 0
    while True:
        page = supabase.storage.from_(BUCKET).list(
            PREFIX, {"limit": 1000, "offset": offset, "sortBy": {"column": "name", "order": "asc"}}) or []
        names.update(f"{PREFIX}/{f['name']}" for f in page if f.get("name"))
        if len(page) < 1000:
            return names
        offset += 1000


def athletes_with_photos():
    rows, start = [], 0
    while True:
        page = (supabase.table("entities")
                .select("id,name,image_url,image_original_url,image_source")
                .not_.is_("image_url", "null").order("id").range(start, start + 999).execute().data or [])
        rows.extend(page)
        if len(page) < 1000:
            return rows
        start += 1000


def download(url):
    for _ in range(3):
        r = requests.get(url, headers=HEADERS, timeout=20)
        if r.status_code == 429:
            time.sleep(int(r.headers.get("Retry-After", 10)))
            continue
        r.raise_for_status()
        return r.content
    raise RuntimeError("rate limited 3 times")


def main():
    files = bucket_files()
    missing = []
    for a in athletes_with_photos():
        url = a.get("image_url") or ""
        if URL_MARKER not in url:
            continue
        path = url.split(URL_MARKER, 1)[1].split("?", 1)[0]
        if path not in files:
            missing.append((a, path))
    print(f"{'LIVE' if LIVE else 'PREVIEW (add --live to restore)'}: {len(files)} files in bucket, "
          f"{len(missing)} athletes' photos missing.")
    if not LIVE:
        for a, path in missing[:10]:
            print(f"   {a['name']}: {path}")
        return

    ok = failed = 0
    for n, (a, path) in enumerate(missing, 1):
        sources = [u for u in (a.get("image_original_url"), a.get("image_source")) if u and u.startswith("http")]
        for src in sources:
            try:
                data = shrink_image(download(src))
                supabase.storage.from_(BUCKET).upload(
                    path, data, {"content-type": "image/jpeg", "cache-control": "3600"})
                ok += 1
                break
            except Exception as e:
                last = e
        else:
            failed += 1
            print(f"   ❌ {a['name']}: {last if sources else 'no source URL'}")
        if n % 25 == 0:
            print(f"   {n}/{len(missing)} done ({ok} restored, {failed} failed)")
        time.sleep(SLEEP_S)
    print(f"\nDone. {ok} restored, {failed} failed.")


if __name__ == "__main__":
    main()
