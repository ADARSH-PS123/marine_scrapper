"""Ship images: the newest photo of each IMO, downloaded, resized and compressed to
DATA_DIR/images/<imo>.jpg and served at /images/<imo>.jpg.

Photos come from layer 2 (photos.imo, with the photographer's name and exact image URLs) and
from IMO layer 1 (imo_gallery.photo_id_1, the newest photo ShipSpotting lists for that IMO).
The newest is the highest photo id of the two. The image keeps its watermark unless the optional
bottom crop cuts it off; the photographer's name is always kept in ship_images.
"""

import io
import math
import os
import sqlite3
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple

from PIL import Image, ImageOps

from .config import IMAGES_DIR
from .scraper import NotFound, ProxyPool, fetch, now_iso, photo_img_url

SIZES = {"big": "Full resolution (up to ~3500 px, ~1–5 MB download)",
         "middle": "Medium (800 px wide, ~400 KB download)"}
WIDTHS = [0, 640, 800, 1024, 1280, 1600, 1920]          # 0 = keep the source width
DEFAULTS = {"size": "big", "max_width": 1280, "quality": 75, "crop_bottom": 0.0}
MIN_QUALITY, MAX_QUALITY = 30, 95
MAX_CROP = 50                                           # crop_bottom: % of the image height cut off the bottom
MIN_FREE_BYTES = 2 * 1024 ** 3                          # an image job stops below 2 GB free disk

# Every IMO with at least one known photo
ALL_IMOS_SQL = ("SELECT imo FROM photos WHERE imo IS NOT NULL "
                "UNION SELECT imo FROM imo_gallery WHERE photo_id_1 IS NOT NULL")


def clean_options(size: str, max_width: Any, quality: Any, crop_bottom: Any = 0) -> Dict[str, Any]:
    try:
        w = int(max_width)
    except (TypeError, ValueError):
        w = DEFAULTS["max_width"]
    try:
        q = int(quality)
    except (TypeError, ValueError):
        q = DEFAULTS["quality"]
    try:
        crop = float(crop_bottom)
    except (TypeError, ValueError):
        crop = DEFAULTS["crop_bottom"]
    if not math.isfinite(crop):
        crop = DEFAULTS["crop_bottom"]
    return {"size": size if size in SIZES else DEFAULTS["size"],
            "max_width": max(0, min(w, 8000)),
            "quality": max(MIN_QUALITY, min(q, MAX_QUALITY)),
            "crop_bottom": round(max(0.0, min(crop, MAX_CROP)), 1)}


def describe(o: Dict[str, Any]) -> str:
    crop = f", bottom {o['crop_bottom']:g}% cropped" if o["crop_bottom"] else ""
    return f"{o['size']}, {str(o['max_width']) + ' px' if o['max_width'] else 'full width'}, quality {o['quality']}{crop}"


def image_path(imo: int):
    return IMAGES_DIR / f"{int(imo)}.jpg"


def disk_free() -> int:
    st = os.statvfs(IMAGES_DIR)
    return st.f_bavail * st.f_frsize


# ---------------------------------------------------------------------------
# Which photo
# ---------------------------------------------------------------------------
def newest_photos(conn: sqlite3.Connection, imos: List[int]) -> Dict[int, Dict[str, Any]]:
    """IMO -> its newest known photo: photo_id, big / middle image URLs, photographer."""
    if not imos:
        return {}
    q = ",".join("?" * len(imos))
    newest = dict(conn.execute(
        f"SELECT imo, MAX(pid) FROM ("
        f"  SELECT imo, photo_id AS pid FROM photos WHERE imo IN ({q})"
        f"  UNION ALL SELECT imo, photo_id_1 FROM imo_gallery WHERE imo IN ({q}) AND photo_id_1 IS NOT NULL"
        f") GROUP BY imo", imos + imos).fetchall())
    pids = list(newest.values())
    known: Dict[int, Tuple[str, str, Optional[str]]] = {}
    if pids:
        qp = ",".join("?" * len(pids))
        for pid, big, middle, who in conn.execute(
                f"SELECT photo_id, image_big, image_middle, photographer FROM photos WHERE photo_id IN ({qp})", pids):
            known[pid] = (big, middle, who)
    out = {}
    for imo, pid in newest.items():
        big, middle, who = known.get(pid) or (photo_img_url(pid, "big"), photo_img_url(pid, "middle"), None)
        out[imo] = {"photo_id": pid, "big": big, "middle": middle, "photographer": who}
    return out


def already_saved(conn: sqlite3.Connection, photos: Dict[int, Dict[str, Any]], options: Dict[str, Any]) -> Set[int]:
    """IMOs whose saved image is already their newest photo, made with the same size / width /
    quality / crop, and whose file is there. Other settings than last time: the image is made again."""
    if not photos:
        return set()
    imos = list(photos)
    q = ",".join("?" * len(imos))
    rows = conn.execute(f"SELECT imo, photo_id, source_size, max_width, quality, crop_bottom FROM ship_images "
                        f"WHERE imo IN ({q})", imos)
    want = (options["size"], options["max_width"], options["quality"], options["crop_bottom"])
    return {imo for imo, pid, *made in rows
            if photos[imo]["photo_id"] == pid and tuple(made) == want and image_path(imo).exists()}


# ---------------------------------------------------------------------------
# Download + compress
# ---------------------------------------------------------------------------
def compress(data: bytes, max_width: int, quality: int, crop_bottom: float = 0) -> Tuple[bytes, int, int, int, int]:
    """JPEG bytes resized to max_width (0 = keep) at `quality`, without the bottom `crop_bottom` % of the height.
    Returns (jpeg, source width, source height, width, height)."""
    img = Image.open(io.BytesIO(data))
    src_w, src_h = img.size
    if max_width and src_w > max_width and img.format == "JPEG":
        # decode at 1/2, 1/4 or 1/8 scale when that is still >= the target: much less CPU and RAM
        img.draft("RGB", (max_width, max(1, src_h * max_width // src_w)))
    img = ImageOps.exif_transpose(img)
    if crop_bottom:      # after the EXIF rotation, so "bottom" is the bottom as seen
        img = img.crop((0, 0, img.width, max(1, round(img.height * (1 - crop_bottom / 100)))))
    if img.mode != "RGB":
        img = img.convert("RGB")
    if max_width and img.width > max_width:
        img = img.resize((max_width, max(1, round(img.height * max_width / img.width))), Image.Resampling.LANCZOS)
    out = io.BytesIO()
    img.save(out, "JPEG", quality=quality, optimize=True, progressive=True)
    return out.getvalue(), src_w, src_h, img.width, img.height


def download(url: str, pool: Optional[ProxyPool], sleep: Callable, log: Callable) -> Tuple[bytes, Optional[str]]:
    try:
        page = fetch(url, pool, sleep, log, binary=True)
    except Exception as e:
        if getattr(getattr(e, "response", None), "status_code", None) == 404:
            nf = NotFound("image not found")
            nf.proxy = getattr(e, "proxy", None)  # type: ignore[attr-defined]
            raise nf from e
        raise
    return page.content, page.proxy


def process(imo: int, photo: Dict[str, Any], options: Dict[str, Any], pool: Optional[ProxyPool],
            sleep: Callable, log: Callable) -> Tuple[Dict[str, Any], Optional[str]]:
    """Worker-thread part of an image job: download, compress, write the file. No database."""
    url = photo[options["size"]]
    data, used = download(url, pool, sleep, log)
    try:
        jpeg, sw, sh, w, h = compress(data, options["max_width"], options["quality"], options["crop_bottom"])
    except Exception as e:
        e.proxy = used  # type: ignore[attr-defined]
        raise
    path = image_path(imo)
    tmp = path.with_suffix(f".{os.getpid()}.{id(jpeg)}.tmp")
    tmp.write_bytes(jpeg)
    os.replace(tmp, path)
    return {"imo": imo, "photo_id": photo["photo_id"], "photographer": photo["photographer"],
            "source_size": options["size"], "source_url": url, "source_bytes": len(data),
            "source_width": sw, "source_height": sh, "width": w, "height": h, "bytes": len(jpeg),
            "max_width": options["max_width"], "quality": options["quality"],
            "crop_bottom": options["crop_bottom"]}, used


_COLS = ["imo", "photo_id", "photographer", "source_size", "source_url", "source_bytes", "source_width",
         "source_height", "width", "height", "bytes", "max_width", "quality", "crop_bottom", "saved_at"]
UPSERT = (f"INSERT INTO ship_images ({', '.join(_COLS)}) VALUES ({', '.join('?' * len(_COLS))}) "
          f"ON CONFLICT(imo) DO UPDATE SET " + ", ".join(f"{c}=excluded.{c}" for c in _COLS[1:]))


def save(conn: sqlite3.Connection, v: Dict[str, Any]) -> None:
    conn.execute(UPSERT, [*(v[c] for c in _COLS[:-1]), now_iso()])


# ---------------------------------------------------------------------------
# Preview (Images page): one image, nothing saved
# ---------------------------------------------------------------------------
_preview_cache: Dict[str, bytes] = {}      # last source image, so moving the slider does not re-download


def preview(conn: sqlite3.Connection, imo: Optional[int], options: Dict[str, Any],
            pool: Optional[ProxyPool]) -> Dict[str, Any]:
    if imo is None:
        row = (conn.execute("SELECT imo FROM photos WHERE imo IS NOT NULL AND photo_id >= "
                            "(ABS(RANDOM()) % (SELECT MAX(photo_id) FROM photos)) ORDER BY photo_id LIMIT 1").fetchone()
               or conn.execute("SELECT imo FROM imo_gallery WHERE photo_id_1 IS NOT NULL AND imo >= "
                               "(SELECT MIN(imo) + ABS(RANDOM()) % (MAX(imo) - MIN(imo) + 1) FROM imo_gallery) "
                               "ORDER BY imo LIMIT 1").fetchone()
               or conn.execute("SELECT imo FROM imo_gallery WHERE photo_id_1 IS NOT NULL LIMIT 1").fetchone())
        if not row:
            raise ValueError("no scraped photos yet: run layer 2 or an IMO layer-1 job first")
        imo = row[0]
    photo = newest_photos(conn, [imo]).get(imo)
    if not photo:
        raise ValueError(f"no known photo for IMO {imo}")
    url = photo[options["size"]]
    data = _preview_cache.get(url)
    if data is None:
        data, _ = download(url, pool, lambda s: time.sleep(s) or False, lambda m: None)
        _preview_cache.clear()
        _preview_cache[url] = data
    jpeg, sw, sh, w, h = compress(data, options["max_width"], options["quality"], options["crop_bottom"])
    return {"imo": imo, "photo_id": photo["photo_id"], "photographer": photo["photographer"],
            "source_url": url, "source_bytes": len(data), "source_width": sw, "source_height": sh,
            "width": w, "height": h, "bytes": len(jpeg), "jpeg": jpeg}


# ---------------------------------------------------------------------------
# Stats + job items
# ---------------------------------------------------------------------------
def stats(conn: sqlite3.Connection) -> Dict[str, Any]:
    n, total, src = conn.execute("SELECT COUNT(*), COALESCE(SUM(bytes), 0), COALESCE(SUM(source_bytes), 0) "
                                 "FROM ship_images").fetchone()
    available = conn.execute(f"SELECT COUNT(*) FROM ({ALL_IMOS_SQL})").fetchone()[0]
    return {"saved": n, "bytes": total, "source_bytes": src, "avg": total // n if n else 0,
            "available": available, "free": disk_free()}


def add_all_imos(conn: sqlite3.Connection, job_id: int) -> None:
    conn.execute(f"INSERT OR IGNORE INTO job_items (job_id, item) SELECT ?, imo FROM ({ALL_IMOS_SQL})", (job_id,))


def add_job_imos(conn: sqlite3.Connection, job_id: int, source_job: int) -> None:
    """IMOs of another job: an IMO layer-1 / image job's items, or the ships of an MMSI layer-1 / layer-2 job."""
    row = conn.execute("SELECT kind FROM jobs WHERE id=?", (source_job,)).fetchone()
    items = "SELECT item FROM job_items WHERE job_id=:src"
    select = {
        "layer1_imo": "SELECT :job, item FROM job_items WHERE job_id=:src",
        "images": "SELECT :job, item FROM job_items WHERE job_id=:src",
        "layer1": f"SELECT DISTINCT :job, imo FROM mmsi_gallery WHERE imo IS NOT NULL AND mmsi IN ({items})",
        "layer2": f"SELECT DISTINCT :job, imo FROM photos WHERE imo IS NOT NULL AND photo_id IN ({items})",
    }.get(row[0] if row else "")
    if select:
        conn.execute(f"INSERT OR IGNORE INTO job_items (job_id, item) {select}", {"job": job_id, "src": source_job})


def recent(conn: sqlite3.Connection, limit: int = 24) -> Iterable[sqlite3.Row]:
    return conn.execute("SELECT i.*, (SELECT name FROM ships s WHERE s.imo = i.imo LIMIT 1) AS ship_name "
                        "FROM ship_images i ORDER BY saved_at DESC LIMIT ?", (limit,)).fetchall()
