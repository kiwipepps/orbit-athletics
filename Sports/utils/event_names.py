"""
Single source of truth for athletics discipline names.

    standardize_event_name("Women's 100 Metres Hurdles (76.2cm)")  -> "100mH (76.2cm)"
    standardize_event_name("110mh")                                -> "110mH"
    standardize_event_name("Men's 10 Kilometres Road")             -> "10km Road"
    discipline_key("1,500m")                                       -> "1500m"   (for details keys)

Canonical style:
  track      100m, 1,500m, 10,000m, Mile, 2 Miles
  hurdles    60mH, 100mH, 110mH, 400mH
  steeple    2,000mSC, 3,000mSC
  field      High Jump, Pole Vault, Long Jump, Triple Jump,
             Shot Put, Discus Throw, Hammer Throw, Javelin Throw, Weight Throw
  combined   Decathlon, Heptathlon, Pentathlon
  walks      5,000m Walk, 10km Walk, Half Marathon Walk
  road       5km Road, 10km Road, Half Marathon, Marathon, Mile Road
  other      Cross Country, Mountain Running Up & Down, Mountain Running Classic Hill, Trail Running
Youth implements / hurdle heights are kept as a suffix: "Shot Put (5kg)", "110mH (91.4cm)".
"""
import re

FIELD = {
    "highjump": "High Jump", "hj": "High Jump",
    "polevault": "Pole Vault", "pv": "Pole Vault",
    "longjump": "Long Jump", "lj": "Long Jump",
    "triplejump": "Triple Jump", "tj": "Triple Jump",
    "shotput": "Shot Put", "shot": "Shot Put", "sp": "Shot Put",
    "discus": "Discus Throw", "discusthrow": "Discus Throw", "dt": "Discus Throw",
    "hammer": "Hammer Throw", "hammerthrow": "Hammer Throw", "ht": "Hammer Throw",
    "javelin": "Javelin Throw", "javelinthrow": "Javelin Throw", "jt": "Javelin Throw",
    "weightthrow": "Weight Throw", "wt": "Weight Throw",
    "decathlon": "Decathlon", "dec": "Decathlon",
    "heptathlon": "Heptathlon", "hep": "Heptathlon",
    "pentathlon": "Pentathlon", "pen": "Pentathlon",
    "marathon": "Marathon", "halfmarathon": "Half Marathon",
    "crosscountry": "Cross Country", "xc": "Cross Country",
    "roadrunning": "Road Running", "racewalking": "Race Walking",
    "mile": "Mile", "onehour": "One Hour", "trailrunning": "Trail Running",
    "mountainrunningupdown": "Mountain Running Up & Down",
    "mountainrunningclassichill": "Mountain Running Classic Hill",
}

# Hurdle / barrier heights given in metres -> the usual cm label
HEIGHT_M_TO_CM = {"0.76": "76.2cm", "0.762": "76.2cm", "0.84": "84.0cm", "0.838": "84.0cm",
                  "0.91": "91.4cm", "0.914": "91.4cm", "0.99": "99.0cm", "1.0": "99.0cm",
                  "1.06": "106.7cm", "1.067": "106.7cm"}

NOISE = re.compile(
    r"\b(women'?s|men'?s|women|men|girls|boys|mixed|final|finals|heats?|semi-?finals?|"
    r"quarter-?finals?|round \d+|qualification|group [a-z]|senior|u\d\d|short track|indoor)\b"
)


def _fmt_m(n: int) -> str:
    return f"{n:,}m"


def _spec(raw_spec: str) -> str:
    """Normalise a bracketed implement/height spec: '1,5kg'->'1.5kg', '500gr'->'500g', '0.76/8.50'->'76.2cm'."""
    s = raw_spec.strip().lower().replace(" ", "")
    s = re.sub(r"(\d),(\d)", r"\1.\2", s)           # European decimal comma
    s = s.replace("gr", "g")
    first = s.split("/")[0]
    if first in HEIGHT_M_TO_CM:
        return HEIGHT_M_TO_CM[first]
    m = re.fullmatch(r"(\d+(?:\.\d+)?)cm(?:/.*)?", s)
    if m:
        return f"{float(m.group(1)):.1f}cm"
    return s


def standardize_event_name(name):
    if not name:
        return ""
    raw = str(name).strip()

    # 1. Pull out bracketed specs, e.g. "(5kg)", "(0.76/8.50)"
    specs = [_spec(x) for x in re.findall(r"\(([^)]*)\)", raw)]
    s = re.sub(r"\([^)]*\)", " ", raw).lower()

    # 2. Drop gender / round / age noise and tidy
    s = NOISE.sub(" ", s)
    s = s.replace("&", " ")
    s = re.sub(r"\brace\b(?!\s*walk)", " ", s)       # "Senior Race" -> gone, "Race Walk" kept for now
    s = s.replace("-", " ")
    s = re.sub(r"\s+", " ", s).strip()

    # 3. Units
    s = re.sub(r"(\d),(\d{3})", r"\1\2", s)           # 10,000 -> 10000
    s = re.sub(r"\b(kilometres|kilometers|kilometre|km)\b", "km", s)
    s = re.sub(r"\b(metres|meters|metre)\b", "m", s)
    s = re.sub(r"(\d+)\s+(km|m)\b", r"\1\2", s)      # "10 km" -> "10km"
    s = re.sub(r"\b(race walk(ing)?|walking)\b", "walk", s)
    s = re.sub(r"\s+", " ", s).strip()
    compact = s.replace(" ", "")

    base = None
    # Hurdles: "100m hurdles", "100mh", "100mH"
    m = re.fullmatch(r"(\d+)m?(h|hurdles)", compact)
    if m:
        base = f"{m.group(1)}mH"
    # Steeplechase: "3000m steeplechase", "3000msc"
    if not base:
        m = re.fullmatch(r"(\d+)m?(sc|steeplechase)", compact)
        if m:
            base = f"{_fmt_m(int(m.group(1)))}SC"
    if not base and compact in ("milesc", "milesteeplechase"):
        base = "Mile SC"
    # Walks
    if not base and "walk" in compact:
        w = compact.replace("track", "").replace("walk", "")
        if re.fullmatch(r"\d+m", w):
            base = f"{_fmt_m(int(w[:-1]))} Walk"
        elif re.fullmatch(r"\d+km", w):
            base = f"{w} Walk"
        elif w in FIELD:
            base = f"{FIELD[w]} Walk"
        elif w == "":
            base = "Race Walking"
    # Road races
    if not base and compact.endswith("road"):
        r = compact[:-4]
        if re.fullmatch(r"\d+km", r):
            base = f"{r} Road"
        elif r == "mile":
            base = "Mile Road"
        elif re.fullmatch(r"\d+miles", r):
            base = f"{r[:-5]} Miles Road"
        elif r in FIELD:
            base = FIELD[r]                        # "half marathon road" -> Half Marathon
    # Plain distances
    if not base:
        m = re.fullmatch(r"(\d+)m", compact)
        if m:
            base = _fmt_m(int(m.group(1)))
    if not base:
        m = re.fullmatch(r"(\d+)km", compact)
        if m:
            base = f"{m.group(1)}km"
    if not base:
        m = re.fullmatch(r"(\d+)miles?", compact)
        if m:
            n = int(m.group(1))
            base = "Mile" if n == 1 else f"{n} Miles"
    if not base:
        m = re.fullmatch(r"(\d+)yards?", compact)
        if m:
            base = f"{m.group(1)} Yards"
    # Named events (field, combined, road, XC...)
    if not base:
        base = FIELD.get(compact)
    # Fallback: tidy title case
    if not base:
        base = " ".join(w.capitalize() if not re.match(r"\d", w) else w for w in s.split())

    return f"{base} ({specs[0]})" if specs and specs[0] else base


def discipline_key(name) -> str:
    """Stable key for entities.details, e.g. ranking_<key>. '1,500m' -> '1500m', 'Shot Put (5kg)' -> 'shotput5kg'."""
    return re.sub(r"[^a-z0-9]", "", standardize_event_name(name).lower())
