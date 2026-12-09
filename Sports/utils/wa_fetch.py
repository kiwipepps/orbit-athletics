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
    last_exc = None
    for attempt in range(retries):
        try:
            r = session.get(url, params=params, timeout=20)
            if r.status_code == 429:
                wait = int(r.headers.get("Retry-After", 5))
                time.sleep(wait)
                continue
            r.raise_for_status()
            r.encoding = "utf-8"
            return r
        except requests.RequestException as e:
            last_exc = e
            time.sleep(1.5 * (attempt + 1))
    raise last_exc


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
