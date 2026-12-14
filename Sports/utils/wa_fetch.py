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
