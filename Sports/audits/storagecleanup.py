import sys
import os

# 🟢 BULLETPROOF IMPORT PATHING
# Tells Python to look one folder up to find 'utils'
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from utils.db_utils import supabase

BUCKET = "entity-images"
PREFIX = "athletes/"

URL_MARKER = f"/public/{BUCKET}/"


def referenced_paths():
    """Every storage path an athlete record points to (ordered paging - see 2026-12-11 incident)."""
    refs = set()
    for table in ("entities", "entity_images"):
        start = 0
        while True:
            rows = (supabase.table(table).select("id,image_url").not_.is_("image_url", "null")
                    .order("id").range(start, start + 999).execute().data or [])
            for r in rows:
                url = r.get("image_url") or ""
                if URL_MARKER in url:
                    refs.add(url.split(URL_MARKER, 1)[1].split("?", 1)[0])
            if len(rows) < 1000:
                break
            start += 1000
    if not refs:
        raise RuntimeError("Found no referenced photos at all - refusing to delete anything.")
    return refs


def cleanup_storage():
    print(f"🧹 Starting Storage Cleanup for {BUCKET}/{PREFIX}...")

    # 1. List all files in the folder
    # We use a large limit to catch everything
    res = supabase.storage.from_(BUCKET).list(PREFIX, {"limit": 10000})
    
    if not res:
        print("Empty bucket or error fetching list.")
        return

    # 2. Group files by athlete ID
    # Filename format: name_ID_timestamp.jpg
    files_by_athlete = {}

    for file in res:
        name = file['name']
        if name == ".emptyFolderPlaceholder": continue
        
        parts = name.replace(".jpg", "").split("_")
        if len(parts) < 2: continue
        
        # The ID is the second to last part (before the timestamp)
        athlete_id = parts[-2]
        
        if athlete_id not in files_by_athlete:
            files_by_athlete[athlete_id] = []
        
        files_by_athlete[athlete_id].append({
            "full_path": f"{PREFIX}{name}",
            "created_at": file['created_at']
        })

    # 3. Identify and Delete Old Files
    # 🟢 SAFETY (2026-12-11): the app shows entities.image_url, which is often an
    # OLDER file than the newest upload (entity_images) - "keep newest, delete the
    # rest" would delete photos the app uses. Never delete a file any record points to.
    referenced = referenced_paths()
    total_deleted = 0
    for athlete_id, versions in files_by_athlete.items():
        if len(versions) <= 1:
            continue
            
        # Sort by creation date (newest first)
        versions.sort(key=lambda x: x['created_at'], reverse=True)
        
        # Keep the first one, delete the rest - except files still referenced
        to_delete = [v['full_path'] for v in versions[1:] if v['full_path'] not in referenced]
        if not to_delete:
            continue
        
        print(f"   - Athlete {athlete_id}: Keeping newest, deleting {len(to_delete)} old files.")
        supabase.storage.from_(BUCKET).remove(to_delete)
        total_deleted += len(to_delete)

    print(f"✅ Cleanup Complete. Removed {total_deleted} duplicate images.")

if __name__ == "__main__":
    cleanup_storage()