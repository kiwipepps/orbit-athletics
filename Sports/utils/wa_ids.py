"""World Athletics athlete ID = the athlete's number (since 2026-12-16).

The number is the same on the old site ("switzerland/simon-ehammer-14730721",
"/athletes/switzerland/simon-ehammer-14730721") and the new one
("https://www.worldathletics.org/en/athletes/simon-ehammer-14730721/", or the
athlete object's "id": 14730721). entities.external_id only accepts digits.

Leading zeros are dropped (2026-12-18): some older profiles were stored as
"014960895" while the new site gives 14960895 - the same athlete, which made the
scrapers create a second profile.
"""
import re

_TRAILING_NUMBER = re.compile(r"(\d+)/?$")


def wa_athlete_id(value):
    """Any WA athlete reference (number, slug or URL) -> "14730721", else None."""
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return str(value) if value > 0 else None
    m = _TRAILING_NUMBER.search(str(value).strip().split("?", 1)[0])
    if not m:
        return None
    number = m.group(1).lstrip("0")
    return number or None
