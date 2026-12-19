"""Proxy list management: parse pasted lists, test proxies."""

import re
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List, Optional, Tuple

from curl_cffi import requests

from .scraper import BASE, HEADERS, impersonate_for, valid_proxy_url

TEST_TIMEOUT_S = 15
TEST_THREADS = 8


def normalize(line: str, default_scheme: str = "http") -> Optional[str]:
    """One proxy line -> scheme://[user:pass@]host:port, or None if it isn't a proxy.

    Accepts:  scheme://user:pass@host:port   host:port   host:port:user:pass (Webshare list format)
              user:pass@host:port
    """
    s = line.split("#", 1)[0].strip()
    if not s:
        return None
    if "://" in s:
        url = s
    else:
        parts = s.split(":")
        if "@" in s:
            url = f"{default_scheme}://{s}"
        elif len(parts) == 2:
            url = f"{default_scheme}://{s}"
        elif len(parts) == 4 and re.fullmatch(r"\d+", parts[1]):
            host, port, user, pw = parts
            url = f"{default_scheme}://{user}:{pw}@{host}:{port}"
        else:
            return None
    return url if valid_proxy_url(url) else None


def parse_list(text: str, default_scheme: str) -> Tuple[List[str], List[str]]:
    """Returns (proxy URLs, lines that could not be read)."""
    good, bad = [], []
    for line in text.splitlines():
        if not line.split("#", 1)[0].strip():
            continue
        url = normalize(line, default_scheme)
        if url:
            good.append(url)
        else:
            bad.append(line.strip()[:80])
    return list(dict.fromkeys(good)), bad


def test_proxy(url: str) -> Dict[str, object]:
    """Exit IP through the proxy, then whether ShipSpotting answers (200) or blocks (403)."""
    out: Dict[str, object] = {"ok": False}
    imp = impersonate_for(url)
    t0 = time.time()
    try:
        r = requests.get("https://api.ipify.org?format=json", impersonate=imp, proxy=url, timeout=TEST_TIMEOUT_S)
        out["ip"] = r.json().get("ip")
        out["ms"] = int((time.time() - t0) * 1000)
    except Exception as e:  # noqa: BLE001
        out["error"] = f"connect failed: {str(e)[:150]}"
        return out
    try:
        r = requests.get(f"{BASE}/photos/gallery?mmsi=636022600", headers=HEADERS, impersonate=imp,
                         proxy=url, timeout=TEST_TIMEOUT_S)
        out["shipspotting"] = r.status_code
        out["ok"] = r.status_code == 200 and "_INITIAL_DATA" in r.text
        if not out["ok"]:
            out["error"] = f"ShipSpotting answered HTTP {r.status_code}"
    except Exception as e:  # noqa: BLE001
        out["error"] = f"ShipSpotting request failed: {str(e)[:150]}"
    return out


def test_many(urls: List[str]) -> Dict[str, Dict[str, object]]:
    with ThreadPoolExecutor(max_workers=TEST_THREADS) as ex:
        return dict(zip(urls, ex.map(test_proxy, urls)))


def describe(result: Dict[str, object]) -> str:
    if result.get("ok"):
        return f"OK  ip {result.get('ip')}  {result.get('ms')} ms  ShipSpotting 200"
    parts = []
    if result.get("ip"):
        parts.append(f"ip {result['ip']}")
    parts.append(str(result.get("error", "failed")))
    return "FAIL  " + "  ".join(parts)
