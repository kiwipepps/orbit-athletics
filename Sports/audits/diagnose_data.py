"""
READ-ONLY data health check. Makes no changes to Supabase.

Run from the Sports folder:
    py -3.13 audits/diagnose_data.py

Reports:
  1. Every distinct events.result.discipline_clean value (with counts + a raw example)
  2. Every ranking_* key used in entities.details (with counts)
  3. Athletes whose stored gender contradicts their results (e.g. "male" but only women's events)
"""
import collections
import os
import sys

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from utils.db_utils import supabase  # noqa: E402

PAGE = 1000


def fetch_all(table, select):
    rows, last_id = [], None
    while True:
        q = supabase.table(table).select(select).order("id").limit(PAGE)
        if last_id is not None:
            q = q.gt("id", last_id)
        data = q.execute().data
        if not data:
            break
        rows.extend(data)
        last_id = data[-1]["id"]
        print(f"   ...{table}: {len(rows)} rows", end="\r", flush=True)
    print()
    return rows


print("Loading events (this can take a few minutes)...")
events = fetch_all("events", "id,entity_id,disc:result->>discipline_clean,raw:result->>event_name_raw")
print("Loading athletes...")
entities = fetch_all("entities", "id,gender,details")

# 1. Disciplines
disc_counts = collections.Counter()
disc_example = {}
for e in events:
    d = e.get("disc") or "(none)"
    disc_counts[d] += 1
    if d not in disc_example and e.get("raw"):
        disc_example[d] = e["raw"]

print("\n===== 1. DISCIPLINE NAMES IN EVENTS =====")
print(f"{len(events)} events, {len(disc_counts)} distinct discipline names")
for d, n in disc_counts.most_common():
    print(f"{n:>8}  {d!r:<28} e.g. {disc_example.get(d, '')!r}")

# 2. Ranking keys
key_counts = collections.Counter()
for ent in entities:
    for k in (ent.get("details") or {}):
        if k.startswith("ranking_"):
            key_counts[k] += 1

print("\n===== 2. RANKING KEYS IN ATHLETE DETAILS =====")
for k, n in sorted(key_counts.items()):
    print(f"{n:>8}  {k!r}")

# 3. Gender vs results
def side(raw):
    r = (raw or "").lower()
    if r.startswith("women") or "women's" in r or r.startswith("w "):
        return "female"
    if r.startswith("men") or "men's" in r:
        return "male"
    return None

seen = collections.defaultdict(collections.Counter)
for e in events:
    s = side(e.get("raw"))
    if s and e.get("entity_id"):
        seen[e["entity_id"]][s] += 1

gender = {ent["id"]: ent.get("gender") for ent in entities}
wrong, mixed = [], 0
for eid, c in seen.items():
    if len(c) > 1:
        mixed += 1
        continue
    only = next(iter(c))
    if gender.get(eid) and gender[eid] != only:
        wrong.append(eid)

print("\n===== 3. GENDER CHECK =====")
print(f"Athletes with gendered results: {len(seen)}")
print(f"Stored gender contradicts ALL their results: {len(wrong)}")
print(f"Results on both men's and women's events (likely merged duplicates): {mixed}")
print(f"Gender totals: {collections.Counter(gender.values())}")
print("\nDone - nothing was changed.")
