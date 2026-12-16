import json
import re
import time

import requests
from bs4 import BeautifulSoup

BASE_URL = "https://worldathletics.org"

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "en-US,en;q=0.9",
}

NEXT_DATA_RE = re.compile(
    r'<script id="__NEXT_DATA__"[^>]*>([\s\S]*?)</script>', re.IGNORECASE
)

session = requests.Session()
session.headers.update(HEADERS)


def _get(url, params=None, retries=3):
    """GET with retries for network errors and rate limits.

    HTTP errors are not retried the same way: World Athletics answers 500 for a
    results page that has nothing posted yet (recent or ongoing meets), so a 5xx
    gets one quick retry and a 4xx none - retrying those 3 times with back-off
    used to cost ~10 s per meet. The HTTPError is raised so callers can tell
    "no results yet" (5xx) apart from a network failure.
    """
    last_exc = None
    server_error_retried = False
    for attempt in range(retries):
        try:
            r = session.get(url, params=params, timeout=20)
        except requests.RequestException as e:
            last_exc = e
            time.sleep(1.5 * (attempt + 1))
            continue
        if r.status_code == 429:
            wait = int(r.headers.get("Retry-After", 5))
            time.sleep(wait)
            continue
        if r.status_code >= 500 and not server_error_retried:
            server_error_retried = True
            time.sleep(1)
            continue
        r.raise_for_status()
        r.encoding = "utf-8"
        return r
    if last_exc:
        raise last_exc
    raise requests.HTTPError(f"Gave up on {url} after {retries} attempts")


def fetch_next_data(url, params=None):
    """GET a worldathletics.org Next.js page and return props.pageProps as a dict."""
    r = _get(url, params=params)
    m = NEXT_DATA_RE.search(r.text)
    if not m:
        raise ValueError(f"__NEXT_DATA__ not found for {url}")
    data = json.loads(m.group(1))
    return data.get("props", {}).get("pageProps", {})


def fetch_html(url, params=None):
    """GET a plain server-rendered worldathletics.org page and return a BeautifulSoup tree."""
    r = _get(url, params=params)
    return BeautifulSoup(r.text, "html.parser")


# =====================================================================
# New worldathletics.org (rolled out Dec 2026, Next.js App Router)
# =====================================================================
# Pages no longer carry __NEXT_DATA__. Their data is in the React Server
# Components "flight" stream: <script>self.__next_f.push([1,"..."])</script>.
# A page download only contains the DEFAULT view (results: one day; rankings:
# women's overall p1). Everything else comes from the page's own "server
# actions": a POST to the page URL with a Next-Action header naming the action.
# Action ids change with every site deploy, so they are looked up by name in
# the page's JS chunks (cached per run, re-looked-up once if a call fails).
NEW_BASE = "https://www.worldathletics.org/en"

_FLIGHT_RE = re.compile(r'self\.__next_f\.push\(\[1,"((?:[^"\\]|\\.)*)"\]\)')
_CHUNK_RE = re.compile(r'<script[^>]+src="(/en/_next/static/chunks/[^"]+\.js)"')
_ACTION_RE = re.compile(r'createServerReference\)\("([0-9a-f]{40,})",[^)]{0,160}?"([A-Za-z0-9_$]+)"\)')
_decoder = json.JSONDecoder()
_action_ids = {}


class SiteChanged(Exception):
    """The page no longer has the data the scraper expects (site changed again)."""


def flight_text(html):
    """Concatenated RSC flight payload of a page."""
    return "".join(json.loads(f'"{m.group(1)}"') for m in _FLIGHT_RE.finditer(html))


def flight_object(text, key):
    """The JSON object stored under "key" in a flight payload (first occurrence)."""
    k = text.find(f'"{key}":')
    if k < 0:
        return None
    start = text.find("{", k + len(key) + 3)
    if start < 0:
        return None
    obj, _ = _decoder.raw_decode(text, start)
    return obj


def fetch_page_object(url, key, params=None):
    """GET a new-site page and return the object under `key` in its flight data."""
    r = _get(url, params=params)
    obj = flight_object(flight_text(r.text), key)
    if obj is None:
        raise SiteChanged(f'"{key}" not found in page data for {r.url}')
    return obj


def _discover_actions(page_url):
    html = _get(page_url).text
    found = {}
    for src in dict.fromkeys(_CHUNK_RE.findall(html)):
        try:
            js = _get(f"https://www.worldathletics.org{src}").text
        except requests.RequestException:
            continue
        for action_id, name in _ACTION_RE.findall(js):
            found[name] = action_id
    return found


def _action_id(page_url, name, refresh=False):
    if refresh or name not in _action_ids:
        _action_ids.update(_discover_actions(page_url))
    if name not in _action_ids:
        raise SiteChanged(f"server action {name} not found on {page_url}")
    return _action_ids[name]


def _parse_rsc(text):
    """Server action response: lines like '0:{...}' / '1:{...}'. Returns row 1."""
    for line in text.split("\n"):
        if line.startswith("1:"):
            return json.loads(line[2:])
    return None


def call_action(page_url, name, args, retries=3):
    """Call one of a page's server actions the way the page itself does.
    Returns the decoded result (None when the site answers 'nothing')."""
    refreshed = False
    last_exc = None
    for attempt in range(retries):
        try:
            action_id = _action_id(page_url, name, refresh=refreshed)
            r = session.post(page_url, data=json.dumps(args), timeout=30, headers={
                "Next-Action": action_id,
                "Accept": "text/x-component",
                "Content-Type": "text/plain;charset=UTF-8",
            })
            if r.status_code == 429:
                time.sleep(int(r.headers.get("Retry-After", 5)))
                continue
            if r.status_code == 404 and not refreshed:
                refreshed = True  # deploy changed the action id
                continue
            r.raise_for_status()
            r.encoding = "utf-8"
            return _parse_rsc(r.text)
        except requests.RequestException as e:
            last_exc = e
            time.sleep(1.5 * (attempt + 1))
    if last_exc:
        raise last_exc
    raise SiteChanged(f"server action {name} kept failing on {page_url}")


def get_json(path, params=None):
    """GET a JSON endpoint on the new site, e.g. /api/competitions."""
    return _get(f"{NEW_BASE}{path}", params=params).json()
