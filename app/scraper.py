"""ShipSpotting fetching and parsing, taken from marine-scrapper (common/scrape.py,
shipspotting/shipspotting.py, shipspotting/shipspotting_mmsi.py).

Layer 1: gallery page for an MMSI (or IMO) -> total photo count + newest 4 photo ids.
Layer 2: photo page for a photo id -> ship + photo details.
Both read the `window._INITIAL_DATA = {...}` object the pages embed.
"""

import json
import re
import sqlite3
import threading
import zlib
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, NamedTuple, Optional, Sequence
from urllib.parse import urlsplit

from curl_cffi import requests
from curl_cffi.requests.exceptions import RequestException

from .db import MAX_IDS, PHOTO_ID_COLS

BASE = "https://www.shipspotting.com"

# ---------------------------------------------------------------------------
# Fetching
# ---------------------------------------------------------------------------
IMPERSONATE = "chrome"                      # direct requests
PROXY_IMPERSONATE = ("chrome", "safari")    # each proxy keeps one of these for good
HEADERS = {"Accept-Language": "en-US,en;q=0.9"}
TIMEOUT_S = 20
MAX_RETRIES = 3          # network errors, 429 and 5xx
MAX_403_RETRIES = 2      # 403: extra tries, each on the next proxy
BLOCK_STATUSES = (403, 429)
PROXY_SCHEMES = ("http", "https", "socks4", "socks4a", "socks5", "socks5h")


class Cancelled(Exception):
    """The job was stopped while this request was waiting to retry."""


class Page(NamedTuple):
    url: str
    status: int
    html: str
    proxy: Optional[str] = None
    content: bytes = b""          # body bytes, filled when fetched with binary=True


class ProxyPool:
    """Round-robin over proxy URLs. Thread-safe; the list can be swapped while a job runs."""

    def __init__(self, proxies: Sequence[str] = ()) -> None:
        self._lock = threading.Lock()
        self.proxies: List[str] = []
        self._i = 0
        self.set(proxies)

    def set(self, proxies: Sequence[str]) -> None:
        with self._lock:
            self.proxies = list(proxies)

    def next(self) -> Optional[str]:
        with self._lock:
            if not self.proxies:
                return None
            p = self.proxies[self._i % len(self.proxies)]
            self._i += 1
            return p

    def __len__(self) -> int:
        return len(self.proxies)


def valid_proxy_url(p: str) -> bool:
    u = urlsplit(p)
    try:
        return u.scheme in PROXY_SCHEMES and bool(u.hostname) and bool(u.port)
    except ValueError:
        return False


def safe_proxy(p: Optional[str]) -> str:
    """Proxy URL with the password hidden."""
    if not p:
        return "direct"
    u = urlsplit(p)
    return f"{u.scheme}://{u.username + ':***@' if u.username else ''}{u.hostname}:{u.port}"


def proxy_host(p: Optional[str]) -> str:
    return (urlsplit(p).hostname or p) if p else "direct"


def impersonate_for(p: Optional[str]) -> str:
    if not p:
        return IMPERSONATE
    return PROXY_IMPERSONATE[zlib.crc32(p.encode()) % len(PROXY_IMPERSONATE)]


def blocked_status(e: BaseException) -> Optional[int]:
    """403/429 behind an HTTP error (block or rate limit), else None."""
    code = getattr(getattr(e, "response", None), "status_code", None)
    return code if code in BLOCK_STATUSES else None


def _raise_for_status(r: Any, p: Optional[str]) -> None:
    try:
        r.raise_for_status()
    except Exception as e:
        e.proxy = p  # type: ignore[attr-defined]
        raise


def fetch(url: str, pool: Optional[ProxyPool] = None,
          sleep: Callable[[float], Any] = lambda s: threading.Event().wait(s),
          log: Callable[[str], None] = lambda m: None, binary: bool = False) -> Page:
    """GET a page, retrying 429/5xx and network errors, a different proxy per attempt.

    With 2+ proxies a 403 is retried on the next proxy (up to MAX_403_RETRIES).
    `sleep(seconds)` is used for waits; if it returns True (a stop Event's wait), the fetch is
    abandoned with Cancelled so the item stays pending instead of burning its retries.
    The proxy used is in Page.proxy, or in the raised error's `.proxy`.
    """
    attempt = retries_403 = 0
    while True:
        p = pool.next() if pool else None
        rotating = pool is not None and len(pool) > 1
        try:
            r = requests.get(url, headers=HEADERS, impersonate=impersonate_for(p),
                             timeout=TIMEOUT_S, proxy=p or None)
        except RequestException as e:
            if attempt >= MAX_RETRIES:
                e.proxy = p  # type: ignore[attr-defined]
                raise
            log(f"request error via {proxy_host(p)}: {str(e)[:120]}, retrying")
        else:
            if r.status_code == 403 and rotating and retries_403 < MAX_403_RETRIES:
                retries_403 += 1
                log(f"HTTP 403 via {proxy_host(p)}, retry {retries_403}/{MAX_403_RETRIES} on next proxy")
                if sleep(1):
                    raise Cancelled()
                continue
            if r.status_code != 429 and r.status_code < 500:
                _raise_for_status(r, p)
                if binary:
                    return Page(r.url, r.status_code, "", p, r.content)
                return Page(r.url, r.status_code, r.text, p)
            if attempt >= MAX_RETRIES:
                _raise_for_status(r, p)
            log(f"HTTP {r.status_code} via {proxy_host(p)}, retrying")
            retry_after = r.headers.get("Retry-After", "")
            if retry_after.isdigit():
                if sleep(min(int(retry_after), 120)):
                    raise Cancelled()
                attempt += 1
                continue
        if sleep(2 ** (attempt + 1)):
            raise Cancelled()
        attempt += 1


def initial_data(html: str) -> Dict[str, Any]:
    m = re.search(r"window\._INITIAL_DATA\s*=\s*", html)
    if not m:
        raise RuntimeError("window._INITIAL_DATA not found (page layout changed or request blocked)")
    data, _ = json.JSONDecoder().raw_decode(html, m.end())
    return data


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ---------------------------------------------------------------------------
# Layer 1: MMSI / IMO -> photo ids
# ---------------------------------------------------------------------------
def gallery_url(mmsi: int, key: str = "mmsi") -> str:
    return f"{BASE}/photos/gallery?{key}={mmsi}"


def parse_mmsi(s: Any) -> Optional[int]:
    """A 9-digit MMSI, or None. Accepts 'MMSI 636022600', ' 636022600 ', '636022600.0', ints."""
    m = re.fullmatch(r"(?:MMSI\s*)?(\d{9})(?:\.0+)?", str(s).strip(), re.I)
    return int(m.group(1)) if m else None


def imo_check_ok(n: int) -> bool:
    """IMO check digit: digits 1-6 weighted 7..2, sum mod 10 == digit 7."""
    d = f"{n:07d}"
    return sum(int(c) * w for c, w in zip(d[:6], range(7, 1, -1))) % 10 == int(d[6])


def parse_imo(s: Any) -> Optional[int]:
    """A 7-digit IMO number with a valid check digit, or None.
    Accepts 'IMO 9811000', 'IMO9811000', ' 9811000 ', '9811000.0', ints."""
    m = re.fullmatch(r"(?:IMO[\s:#-]*)?(\d{7})(?:\.0+)?", str(s).strip(), re.I)
    if not m or m.group(1) == "0000000":
        return None
    n = int(m.group(1))
    return n if imo_check_ok(n) else None


def _item_imo(item: Dict[str, Any]) -> Optional[int]:
    m = re.fullmatch(r"\d{7}", str(item.get("imo_no") or "").strip())
    return int(m.group(0)) if m and m.group(0) != "0000000" else None


def _item_mmsi(item: Dict[str, Any]) -> Optional[int]:
    for k in ("mmsi_no", "mmsi_code"):
        n = parse_mmsi(item.get(k) or "")
        if n:
            return n
    return None


def extract_gallery(mmsi: int, raw: Dict[str, Any], key: str = "mmsi") -> Dict[str, Any]:
    """Gallery data for the searched number. key='mmsi' (mmsi is the input; imo comes from the
    photos) or key='imo' (the input is an IMO; mmsi comes from the photos)."""
    ph = raw.get("photos")
    if not isinstance(ph, dict) or not isinstance(ph.get("items"), list):
        raise RuntimeError("gallery data not found (page layout changed or request blocked)")
    items = ph["items"]
    other, find = ("imo", _item_imo) if key == "mmsi" else ("mmsi", _item_mmsi)
    return {
        key: mmsi,
        other: next((i for i in map(find, items) if i), None),
        "ship_name": items[0].get("title") if items else None,
        "total_photos": int(ph.get("count") or 0),
        "photo_ids": [it["lid"] for it in items[:MAX_IDS]],
    }


def scrape_mmsi(mmsi: int, pool: Optional[ProxyPool], sleep: Callable, log: Callable):
    page = fetch(gallery_url(mmsi), pool, sleep, log)
    return extract_gallery(mmsi, initial_data(page.html)), page.proxy


def scrape_imo(imo: int, pool: Optional[ProxyPool], sleep: Callable, log: Callable):
    page = fetch(gallery_url(imo, "imo"), pool, sleep, log)
    return extract_gallery(imo, initial_data(page.html), "imo"), page.proxy


_GALLERY_COLS = ["mmsi", "imo", "ship_name", "total_photos", *PHOTO_ID_COLS, "scraped_at"]
UPSERT_GALLERY = (
    f"INSERT INTO mmsi_gallery ({', '.join(_GALLERY_COLS)}) VALUES ({', '.join('?' * len(_GALLERY_COLS))}) "
    f"ON CONFLICT(mmsi) DO UPDATE SET " + ", ".join(f"{c}=excluded.{c}" for c in _GALLERY_COLS[1:]))


def save_gallery(conn: sqlite3.Connection, g: Dict[str, Any]) -> None:
    ids = (g["photo_ids"] + [None] * MAX_IDS)[:MAX_IDS]
    conn.execute(UPSERT_GALLERY, [g["mmsi"], g["imo"], g["ship_name"], g["total_photos"], *ids, now_iso()])


_IMO_GALLERY_COLS = ["imo", "mmsi", "ship_name", "total_photos", *PHOTO_ID_COLS, "scraped_at"]
UPSERT_IMO_GALLERY = (
    f"INSERT INTO imo_gallery ({', '.join(_IMO_GALLERY_COLS)}) "
    f"VALUES ({', '.join('?' * len(_IMO_GALLERY_COLS))}) "
    f"ON CONFLICT(imo) DO UPDATE SET " + ", ".join(f"{c}=excluded.{c}" for c in _IMO_GALLERY_COLS[1:]))


def save_imo_gallery(conn: sqlite3.Connection, g: Dict[str, Any]) -> None:
    ids = (g["photo_ids"] + [None] * MAX_IDS)[:MAX_IDS]
    conn.execute(UPSERT_IMO_GALLERY, [g["imo"], g["mmsi"], g["ship_name"], g["total_photos"], *ids, now_iso()])


# ---------------------------------------------------------------------------
# Layer 2: photo id -> ship + photo details
# ---------------------------------------------------------------------------
class NotFound(Exception):
    """The id has no photo (deleted or never existed)."""


def photo_page_url(lid: int) -> str:
    return f"{BASE}/photos/{lid}"


def photo_img_url(lid: int, size: str = "big", ext: str = "jpg", changed: int = 0) -> str:
    d = str(lid)[::-1][:3]
    return f"{BASE}/photos/{size}/{'/'.join(d)}/{lid}.{ext}?cb={changed or 0}"


def _num_id(*vals: Any) -> Optional[int]:
    for v in vals:
        try:
            n = int(str(v).strip())
        except (TypeError, ValueError):
            continue
        if n > 0:
            return n
    return None


def _blank(v: Any) -> Any:
    return None if v in ("", None) else v


def _ts(v: Optional[int]) -> Optional[str]:
    return datetime.fromtimestamp(v, timezone.utc).isoformat() if v else None


def _day(v: Optional[int]) -> Optional[str]:
    return datetime.fromtimestamp(v, timezone.utc).date().isoformat() if v else None


def _location(p: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "port": _blank(p.get("port_portname")),
        "main_port": _blank(p.get("port_mainport")),
        "country": _blank(p.get("port_country")),
        "location": _blank(p.get("location")),
        "latitude": p.get("latitude") or None,
        "longitude": p.get("longitude") or None,
    }


def extract_photo(raw: Dict[str, Any]) -> Dict[str, Any]:
    pd = raw.get("page_data")
    if not isinstance(pd, dict) or not pd.get("photo"):
        raise NotFound("no photo with this id")
    p, s = pd["photo"], pd.get("ship_data") or {}
    ext, changed, lid = p.get("ext", "jpg"), p.get("changed"), p["lid"]
    more = []
    for x in (pd.get("more_of_this_ship") or {}).get("items") or []:
        more.append({
            "photo_id": x["lid"], "title": x.get("title"), "photo_taken": _day(x.get("photo_date")),
            "port": _blank(x.get("port_portname")), "country": _blank(x.get("port_country")),
            "image_big": photo_img_url(x["lid"], "big", x.get("ext", "jpg"), x.get("changed")),
            "image_middle": photo_img_url(x["lid"], "middle", x.get("ext", "jpg"), x.get("changed")),
        })
    return {
        "photo_id": lid,
        "url": photo_page_url(lid),
        "title": p.get("title"),
        "description": _blank(p.get("description")),
        "category": {"id": p.get("cid"), "name": pd.get("category_name")},
        "photographer": {"id": p.get("submitter"), "name": pd.get("print_photographer")},
        "uploaded_at": _ts(p.get("date")),
        "photo_taken": _day(p.get("photo_date")),
        "views": p.get("views"),
        "likes": pd.get("likes"),
        "resolution": {"width": p.get("res_x"), "height": p.get("res_y")},
        "images": {
            "big": photo_img_url(lid, "big", ext, changed),
            "middle": photo_img_url(lid, "middle", ext, changed),
        },
        "location": _location(p),
        "light": {
            "id": _blank(p.get("light_id")) or None,
            "type": _blank(p.get("light_type")),
            "name": _blank(p.get("light_name")),
        },
        "ship": {
            "name": s.get("name") or p.get("title"),
            "imo": _num_id(s.get("imo_no"), p.get("imo_no")),
            "mmsi": _num_id(s.get("mmsi_code"), p.get("mmsi_no")),
            "eni": _num_id(p.get("eni_no")),
            "pennant": _blank(p.get("pen_no")),
            "call_sign": s.get("call_sign"),
            "status": s.get("status"),
            "vessel_type": s.get("vessel_type"),
            "gross_tonnage": s.get("gross_tonnage"),
            "summer_dwt": s.get("summer_dwt"),
            "length_m": s.get("length"),
            "beam_m": s.get("beam"),
            "draught_m": s.get("draught"),
            "build_year": s.get("build"),
            "builder": s.get("builder"),
            "flag": s.get("flag"),
            "home_port": s.get("home_port"),
            "class_society": s.get("class_society"),
            "dual_class_society": s.get("dual_class_society"),
            "manager": s.get("manager"),
            "owner": s.get("owner"),
            "former_name": s.get("former_name"),
            "last_known_flag": s.get("last_known_flag"),
            "shipspotting_ship_id": s.get("uniqueid"),
            "data_updated_at": s.get("changed"),
            "ais": pd.get("ais") or None,
            "history": pd.get("history") or [],
        },
        "ship_total_photos": pd.get("total_photos"),
        "ship_photographers": [
            {"id": x.get("submitter"), "name": x.get("real_name"), "photos": x.get("number")}
            for x in pd.get("photographers") or []
        ],
        "ship_categories": [
            {"id": x.get("cid"), "name": x.get("title"), "photos": x.get("number")}
            for x in pd.get("categories") or []
        ],
        "comments": (pd.get("comments") or {}).get("comments") or [],
        "comments_total": (pd.get("comments") or {}).get("total", 0),
        "more_of_this_ship": more,
    }


def scrape_photo(lid: int, pool: Optional[ProxyPool], sleep: Callable, log: Callable):
    page = fetch(photo_page_url(lid), pool, sleep, log)
    return extract_photo(initial_data(page.html)), page.proxy


SHIP_COLS = [
    "ship_id", "imo", "mmsi", "name", "call_sign", "status", "vessel_type", "gross_tonnage",
    "summer_dwt", "length_m", "beam_m", "draught_m", "build_year", "builder", "flag", "home_port",
    "class_society", "dual_class_society", "manager", "owner", "former_name", "last_known_flag",
    "total_photos", "data_updated_at", "scraped_at",
]
PHOTO_COLS = [
    "photo_id", "ship_id", "url", "title", "imo", "mmsi", "category_id", "category",
    "photographer_id", "photographer", "photo_taken", "uploaded_at", "views", "likes",
    "comments_total", "width", "height", "image_big", "image_middle", "port", "main_port",
    "country", "location", "latitude", "longitude", "description", "extra_json", "scraped_at",
]


def _upsert_sql(table: str, cols: List[str], key: str) -> str:
    sets = ", ".join(f"{c}=excluded.{c}" for c in cols if c != key)
    return (f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))}) "
            f"ON CONFLICT({key}) DO UPDATE SET {sets}")


UPSERT_SHIP = _upsert_sql("ships", SHIP_COLS, "ship_id")
UPSERT_PHOTO = _upsert_sql("photos", PHOTO_COLS, "photo_id")


def save_photo(conn: sqlite3.Connection, d: Dict[str, Any]) -> None:
    now = now_iso()
    s, loc = d["ship"], d["location"]
    ship_id = s.get("shipspotting_ship_id")
    if ship_id:
        ship = {k: s.get(k) for k in SHIP_COLS}
        ship.update(ship_id=ship_id, total_photos=d.get("ship_total_photos"), scraped_at=now)
        conn.execute(UPSERT_SHIP, [ship[c] for c in SHIP_COLS])
    extra = {
        "comments": d["comments"],
        "ship_photographers": d["ship_photographers"],
        "ship_categories": d["ship_categories"],
        "ais": s.get("ais"),
        "history": s.get("history"),
        "light": d["light"],
        "eni": s.get("eni"),
        "pennant": s.get("pennant"),
        "more_of_this_ship": d["more_of_this_ship"],
    }
    photo = {
        "photo_id": d["photo_id"], "ship_id": ship_id, "url": d["url"], "title": d["title"],
        "imo": s.get("imo"), "mmsi": s.get("mmsi"),
        "category_id": d["category"]["id"], "category": d["category"]["name"],
        "photographer_id": d["photographer"]["id"], "photographer": d["photographer"]["name"],
        "photo_taken": d["photo_taken"], "uploaded_at": d["uploaded_at"],
        "views": d["views"], "likes": d["likes"], "comments_total": d["comments_total"],
        "width": d["resolution"]["width"], "height": d["resolution"]["height"],
        "image_big": d["images"]["big"], "image_middle": d["images"]["middle"],
        **{k: loc[k] for k in ("port", "main_port", "country", "location", "latitude", "longitude")},
        "description": d["description"],
        "extra_json": json.dumps(extra, ensure_ascii=False),
        "scraped_at": now,
    }
    conn.execute(UPSERT_PHOTO, [photo[c] for c in PHOTO_COLS])


def save_missing(conn: sqlite3.Connection, lid: int) -> None:
    conn.execute("INSERT OR REPLACE INTO missing VALUES (?, ?)", (lid, now_iso()))
