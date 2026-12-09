import os
import re
from datetime import datetime, timedelta
from dotenv import load_dotenv
from supabase import create_client, Client

# --- 1. SETUP & CONNECTION ---
# 🟢 BULLETPROOF .ENV PATHING (Forces it to look one folder up)
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
env_path = os.path.abspath(os.path.join(BASE_DIR, "..", ".env"))
load_dotenv(dotenv_path=env_path)

url = os.getenv("SUPABASE_URL")
key = os.getenv("SUPABASE_KEY")

if not url or not key:
    raise ValueError(f"Missing SUPABASE_URL or SUPABASE_KEY. Please check your .env file at {env_path}")

supabase: Client = create_client(url, key)

# --- 2. HELPER FUNCTIONS ---

def create_slug(name, nationality):
    nat_str = nationality if nationality and nationality.lower() != "none" else "unk"
    raw_string = f"{name} {nat_str}"
    slug = raw_string.lower().strip()
    slug = re.sub(r'[^a-z0-9\s-]', '', slug)
    slug = re.sub(r'[\s]+', '-', slug)
    return slug

def upsert_entity(data_or_name, nationality=None, discipline=None):
    """
    Smart Upsert. Dedupes by external_id (World Athletics' own stable athlete
    ID, e.g. urlSlug "switzerland/simon-ehammer-14730721") when available —
    that's authoritative and avoids the name+nationality slug-guessing entirely.
    Falls back to the slug-based 'UNK' merging logic when external_id is absent
    (not yet re-scraped rows) or not found, same as before.
    """
    if isinstance(data_or_name, dict):
        athlete_data = data_or_name
        name = athlete_data.get("name")
        nationality = athlete_data.get("nationality")
        gender = athlete_data.get("gender", "male")
        dob = athlete_data.get("date_of_birth") or athlete_data.get("dob")
        external_id = athlete_data.get("external_id")
    else:
        name = data_or_name
        gender = "male"
        dob = None
        external_id = None

    if nationality in ["UNK", "None", ""]:
        nationality = None

    target_slug = create_slug(name, nationality)
    fallback_slug = create_slug(name, "unk")

    new_details = {}
    if isinstance(data_or_name, dict) and "details" in data_or_name:
         new_details = data_or_name["details"]

    entity_id = None
    existing_data = None
    matched_by_slug = False

    try:
        if external_id:
            response_ext = supabase.table("entities").select("*").eq("external_id", external_id).execute()
            if response_ext.data:
                existing_data = response_ext.data[0]

        if not existing_data:
            response = supabase.table("entities").select("*").eq("slug", target_slug).execute()
            if response.data:
                existing_data = response.data[0]
                matched_by_slug = True
            elif nationality:
                response_fallback = supabase.table("entities").select("*").eq("slug", fallback_slug).execute()
                if response_fallback.data:
                    existing_data = response_fallback.data[0]
                    matched_by_slug = True
                    supabase.table("entities").update({
                        "slug": target_slug,
                        "nationality": nationality
                    }).eq("id", existing_data["id"]).execute()

    except Exception as e:
        print(f"Error querying Supabase: {e}")
        return None

    if existing_data:
        entity_id = existing_data["id"]
        current_details = existing_data.get("details") or {}
        needs_update = False
        for k, v in new_details.items():
            if k not in current_details or current_details[k] != v:
                current_details[k] = v
                needs_update = True
        update_payload = {}
        if needs_update: update_payload["details"] = current_details
        if dob and not existing_data.get("date_of_birth"): update_payload["date_of_birth"] = dob
        # 🟢 Backfill external_id onto rows matched via the slug fallback so they
        # gain a stable ID as they get re-scraped, without a bulk migration.
        if matched_by_slug and external_id and not existing_data.get("external_id"):
            update_payload["external_id"] = external_id
        if update_payload:
            supabase.table("entities").update(update_payload).eq("id", entity_id).execute()
        return entity_id
    else:
        payload = {
            "name": name,
            "slug": target_slug,
            "category": "Sport",
            "subcategory": "Athletics",
            "nationality": nationality or "UNK",
            "gender": gender,
            "details": new_details,
            "date_of_birth": dob,
            "external_id": external_id
        }
        insert_res = supabase.table("entities").insert(payload).execute()
        return insert_res.data[0]["id"]

def upsert_athlete_image(entity_id, public_url):
    try:
        supabase.table("entity_images").upsert({
            "entity_id": entity_id,
            "image_url": public_url,
            "updated_at": "now()"
        }, on_conflict="entity_id").execute()
    except Exception as e:
        print(f"   ❌ Database update failed: {e}")

# 🟢 NEW: Find or Create the Main 'Decathlon' Card
def get_or_create_parent_event(entity_id, meet_name, date_iso, combined_type):
    # Unique key for the summary card: "Decathlon|Overall|Meet Name"
    parent_key = f"{combined_type}|Overall|{meet_name}"
    
    # 1. Check if it exists
    res = supabase.table("events").select("id").match({
        "entity_id": entity_id,
        "event_key": parent_key
    }).execute()
    
    if res.data:
        return res.data[0]['id']

    # 2. Create if missing. Uses upsert (not a raw insert) because a child job
    # racing the parent's own direct write (both run concurrently in the
    # WRITE_WORKERS thread pool) could otherwise hit a duplicate-key error on
    # (entity_id, event_key) - the parent's own upsert will overwrite this
    # placeholder with the real result moments later regardless.
    new_parent = {
        "entity_id": entity_id,
        "title": combined_type, # Just "Decathlon"
        "start_time": f"{date_iso}T00:00:00Z",
        "category": "Athletics",
        "status": "completed",
        "event_key": parent_key,
        "is_parent": True,
        "result": {"status": "Aggregated"}
    }

    ins = supabase.table("events").upsert(new_parent, on_conflict="entity_id,event_key").execute()
    return ins.data[0]['id']

# 🟢 UPDATED: Handles Parent/Child Linking
def upsert_event(entity_id, event_data, combined_context=None):
    iso_timestamp = f"{event_data['date']}T00:00:00Z"
    full_title = event_data["meet_name"]

    event_key = event_data.get("event_key")
    if not event_key:
        evt_name = event_data.get("event_name", "")
        if evt_name:
            event_key = f"{evt_name}|Upcoming"
        else:
            res = event_data.get("result_data") or {}
            disc = res.get("discipline_clean") or ""
            rnd = res.get("round_label") or ""
            event_key = f"{disc}|{rnd}".strip("|") if (disc or rnd) else full_title

    parent_id = None
    is_parent = False
    
    # Logic: If this is a Decathlon sub-event, link it to the main card
    if combined_context:
        c_type = combined_context['type'] # "Decathlon"
        
        if combined_context['is_child']:
            # Find/Create the Parent Card
            parent_id = get_or_create_parent_event(entity_id, full_title, event_data['date'], c_type)
        else:
            # This IS the Summary Card
            event_key = f"{c_type}|Overall|{full_title}"
            is_parent = True
            full_title = c_type 

    payload = {
        "entity_id": entity_id,
        "title": full_title,
        "start_time": iso_timestamp,
        "category": "Athletics",
        "status": event_data["status"],
        "result": event_data["result_data"],
        "event_key": event_key,
        "parent_event_id": parent_id,
        "is_parent": is_parent
    }

    try:
        supabase.table("events").upsert(
            payload,
            on_conflict="entity_id,event_key"
        ).execute()
    except Exception as e:
        print(f"Error upserting event: {e}")

def standardize_event_name(name):
    """
    Centralized logic to clean event names from any source (URL slugs, Result tables, CSVs).
    Input examples: "shot-put", "Women's 100m Final", "10000m", "3000mSC"
    Output examples: "Shot Put", "100m", "10,000m", "3,000mSC"
    """
    if not name: return ""
    
    # 1. Normalize basic text
    name = name.lower()
    name = name.replace("short track", "")
    name = name.replace("cross country", "XC")
    # Remove noise words often found in result tables
    name = re.sub(r"\b(women's|men's|women|men|final|heats|heat|semi-final|round \d+|qualification|group [a-z]|senior race|u20 race|race)\b", "", name)
    name = re.sub(r"\s+", " ", name).strip()
    
    # 2. Map Common Shortcodes & Slugs
    slug_map = {
        "sp": "Shot Put", "shotput": "Shot Put", "shot-put": "Shot Put",
        "dt": "Discus", "discus": "Discus", "discus-throw": "Discus",
        "jt": "Javelin", "javelin": "Javelin", "javelin-throw": "Javelin",
        "ht": "Hammer Throw", "hammer": "Hammer Throw", "hammer-throw": "Hammer Throw",
        "lj": "Long Jump", "longjump": "Long Jump", "long-jump": "Long Jump",
        "tj": "Triple Jump", "triplejump": "Triple Jump", "triple-jump": "Triple Jump",
        "hj": "High Jump", "highjump": "High Jump", "high-jump": "High Jump",
        "pv": "Pole Vault", "polevault": "Pole Vault", "pole-vault": "Pole Vault",
        "wt": "Weight Throw", "weightthrow": "Weight Throw", "weight-throw": "Weight Throw",
        "dec": "Decathlon", "hep": "Heptathlon", "pen": "Pentathlon"
    }
    if name in slug_map:
        return slug_map[name]

    # 3. Hurdles Standardization
    if "110m" in name and "hurdles" in name: return "110mH"
    if "100m" in name and "hurdles" in name: return "100mH"
    if "400m" in name and "hurdles" in name: return "400mH"
    
    # 4. Steeplechase
    if "3000m" in name and "steeplechase" in name: return "3,000mSC"
    if "2000m" in name and "steeplechase" in name: return "2,000mSC"

    # 5. Walks
    if "walk" in name:
        if "20km" in name: return "20km Walk"
        if "35km" in name: return "35km Walk"
        if "50km" in name: return "50km Walk"
        if "10000" in name: return "10,000m Walk"
        # Generic fallback
        return name.replace("walk", " Walk").title()

    # 6. Distance Formatting (Add commas: 10000m -> 10,000m)
    # Fix spacing first: "10000 m" -> "10000m"
    name = name.replace("metres", "m").replace("meters", "m")
    name = re.sub(r"(\d)\s+m\b", r"\1m", name)
    
    match = re.match(r"^(\d+)m$", name)
    if match:
        dist = int(match.group(1))
        return f"{dist:,}m"

    # 7. Fallback Title Case
    return name.title()

# 🟢 CONSOLIDATED: single source of truth for combined-events (Decathlon/Heptathlon/
# Pentathlon) parent/child linking. Previously duplicated between WorldAthleticsResults.py
# and audits/fix_combined_events.py, and had drifted — this uses the more complete
# whitelist (space-free entries, matching how normalize_combined() strips spaces) from
# the audits/ version, plus the "short track"/comma handling from the scraper's version.
COMBINED_EVENT_SUB_WHITELIST = {
    'Decathlon': [
        '100m', '400m', '1500m', '110mH', '110mHurdles',
        'LongJump', 'HighJump', 'PoleVault', 'ShotPut', 'Discus', 'Javelin',
        '100Metres', '400Metres', '1500Metres', '110MetresHurdles'
    ],
    'Heptathlon': [
        '100mH', '100mHurdles', '200m', '800m',
        'HighJump', 'ShotPut', 'LongJump', 'Javelin',
        '60m', '1000m', '60mH', '60mHurdles', 'PoleVault',
        '100MetresHurdles', '200Metres', '800Metres', '60Metres'
    ],
    'Pentathlon': [
        '60mH', '60mHurdles', '800m',
        'HighJump', 'ShotPut', 'LongJump',
        '60MetresHurdles', '800Metres'
    ]
}

def normalize_combined(s):
    if not s: return ""
    s = str(s).lower().replace("short track", "").replace("shorttrack", "").replace(",", "")
    return s.replace(" ", "").strip()

def run_combined_events_fix():
    print("\n🧹 Running Post-Scrape Cleanup (Linking Combined Events)...")

    res = supabase.table("events").select("entity_id, start_time, result, event_key, title").or_("event_key.ilike.%Decathlon%,event_key.ilike.%Heptathlon%,event_key.ilike.%Pentathlon%").execute()
    triggers = res.data
    if not triggers: return

    targets = {}
    for t in triggers:
        if not t['start_time']: continue
        date_str = t['start_time'][:10]
        key = (t['entity_id'], date_str)
        raw_str = str(t.get('result', {}))
        evt_key = str(t.get('event_key', ''))

        if "Decathlon" in raw_str or "Decathlon" in evt_key: c_type = "Decathlon"
        elif "Heptathlon" in raw_str or "Heptathlon" in evt_key: c_type = "Heptathlon"
        else: c_type = "Pentathlon"

        current_title = t.get('title', '')
        if key not in targets:
            targets[key] = {'type': c_type, 'meet_name': current_title}
        elif targets[key]['meet_name'] in ['Decathlon', 'Heptathlon', 'Pentathlon'] and current_title not in ['Decathlon', 'Heptathlon', 'Pentathlon']:
            targets[key]['meet_name'] = current_title

    count = 0
    for (entity_id, date_str), info in targets.items():
        c_type = info['type']
        all_events = supabase.table("events").select("*").eq("entity_id", entity_id).execute().data
        dt_start = datetime.strptime(date_str, "%Y-%m-%d")
        dt_end = dt_start + timedelta(days=3)
        meet_events = [e for e in all_events if e['start_time'] and dt_start <= datetime.strptime(e['start_time'][:10], "%Y-%m-%d") < dt_end]

        if len(meet_events) < 2: continue

        real_meet_name = info['meet_name']
        if real_meet_name in ['Decathlon', 'Heptathlon', 'Pentathlon']:
            for child in meet_events:
                if child['title'] not in ['Decathlon', 'Heptathlon', 'Pentathlon']:
                    real_meet_name = child['title']; break

        parent_rows = [e for e in meet_events if e.get('is_parent') is True]
        if parent_rows:
            parent_id = parent_rows[0]['id']
            if parent_rows[0]['title'] in ['Decathlon', 'Heptathlon', 'Pentathlon'] and real_meet_name != parent_rows[0]['title']:
                supabase.table("events").update({"title": real_meet_name}).eq("id", parent_id).execute()
        else:
            parent_key = f"{c_type}|Overall|{real_meet_name}"
            supabase.table("events").upsert({
                "entity_id": entity_id, "title": real_meet_name, "start_time": meet_events[0]['start_time'],
                "category": "Athletics", "status": "completed", "is_parent": True,
                "event_key": parent_key, "result": {"status": "Aggregated"}
            }, on_conflict="entity_id,event_key").execute()

            p_fetch = supabase.table("events").select("id").eq("entity_id", entity_id).eq("event_key", parent_key).execute()
            if not p_fetch.data: continue
            parent_id = p_fetch.data[0]['id']

        valid_subs = COMBINED_EVENT_SUB_WHITELIST[c_type]
        for child in meet_events:
            if child['id'] == parent_id or child.get('parent_event_id'): continue
            norm_raw = normalize_combined(child.get('result', {}).get('event_name_raw', ''))
            norm_disc = normalize_combined(child.get('result', {}).get('discipline_clean', ''))
            norm_type = normalize_combined(c_type)
            is_sub = (norm_type in normalize_combined(child.get('event_key', '')) or norm_type in norm_raw)
            if not is_sub:
                for sub in valid_subs:
                    if sub.lower() in norm_disc or sub.lower() in norm_raw: is_sub = True; break

            if is_sub:
                if norm_disc == norm_type:
                    supabase.table("events").update({"result": child['result']}).eq("id", parent_id).execute()
                    supabase.table("events").delete().eq("id", child['id']).execute()
                else:
                    supabase.table("events").update({"parent_event_id": parent_id}).eq("id", child['id']).execute()
        count += 1
    print(f"✅ Cleanup Complete. Processed {count} groups.")