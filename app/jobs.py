"""Creating jobs: parse uploaded MMSI / photo id lists, or feed layer-1 results to layer 2."""

import csv
import io
import re
import sqlite3
from typing import Any, BinaryIO, Dict, Iterable, Iterator, List, Optional, Tuple

from . import db
from .scraper import now_iso, parse_mmsi

INSERT_BATCH = 5000


def _text_lines(f: BinaryIO) -> Iterator[str]:
    """Decode an uploaded file line by line without loading it all into memory."""
    yield from io.TextIOWrapper(f, encoding="utf-8-sig", errors="replace", newline="")


def read_values(f: BinaryIO, filename: str, column: str) -> Iterator[str]:
    """Values from an upload: a CSV with a `column` header (case-insensitive, else the first
    column), or plain text with one value per line (# comments ok)."""
    lines = _text_lines(f)
    first = next(lines, None)
    if first is None:
        return
    looks_csv = filename.lower().endswith(".csv") or "," in first or ";" in first or "\t" in first
    if not looks_csv:
        for line in _chain([first], lines):
            yield line.split("#", 1)[0].strip()
        return
    dialect = csv.excel
    try:
        dialect = csv.Sniffer().sniff(first, delimiters=",;\t")
    except csv.Error:
        pass
    reader = csv.reader(_chain([first], lines), dialect)
    header = next(reader, [])
    names = [h.strip().lower() for h in header]
    if column in names:
        idx = names.index(column)
    else:
        idx = 0
        yield header[0] if header else ""     # no header row: the first line is data
    for row in reader:
        if len(row) > idx:
            yield row[idx]


def _chain(*its: Iterable[str]) -> Iterator[str]:
    for it in its:
        yield from it


def parse_photo_id(s: Any) -> Optional[int]:
    """A photo id: digits, or a shipspotting.com/photos/<id> URL."""
    m = re.fullmatch(r"(?:https?://(?:www\.)?shipspotting\.com/photos/)?(\d{1,10})/?(?:\.0+)?", str(s).strip())
    return int(m.group(1)) if m and int(m.group(1)) > 0 else None


def create_job(conn: sqlite3.Connection, kind: str, name: str, source: str, params: Dict[str, Any]) -> int:
    cur = conn.execute(
        "INSERT INTO jobs (kind, name, state, source, workers, delay, use_proxies, skip_existing, "
        "backoff_after, max_backoffs, max_delay, created_at) VALUES (?, ?, 'queued', ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (kind, name, source, params["workers"], params["delay"], int(params["use_proxies"]),
         int(params["skip_existing"]), params["backoff_after"], params["max_backoffs"],
         params["max_delay"], now_iso()))
    return int(cur.lastrowid)


def add_items(conn: sqlite3.Connection, job_id: int, values: Iterable[str], kind: str) -> Tuple[int, int]:
    """Insert parsed items (deduplicated). Returns (added, rejected)."""
    parse = parse_mmsi if kind == "layer1" else parse_photo_id
    batch: List[Tuple[int, int]] = []
    rejected = 0
    for v in values:
        if not str(v).strip():
            continue
        n = parse(v)
        if n is None:
            rejected += 1
            continue
        batch.append((job_id, n))
        if len(batch) >= INSERT_BATCH:
            conn.executemany("INSERT OR IGNORE INTO job_items (job_id, item) VALUES (?, ?)", batch)
            batch.clear()
    if batch:
        conn.executemany("INSERT OR IGNORE INTO job_items (job_id, item) VALUES (?, ?)", batch)
    return update_total(conn, job_id), rejected


def update_total(conn: sqlite3.Connection, job_id: int) -> int:
    total = conn.execute("SELECT COUNT(*) FROM job_items WHERE job_id=?", (job_id,)).fetchone()[0]
    conn.execute("UPDATE jobs SET total=? WHERE id=?", (total, job_id))
    return int(total)


def add_layer2_from_layer1(conn: sqlite3.Connection, job_id: int, ids: str,
                           layer1_job: Optional[int]) -> int:
    """Photo ids from mmsi_gallery: ids='newest' (photo_id_1) or 'all' (photo_id_1..4).
    layer1_job: only MMSIs of that layer-1 job; None = every MMSI in mmsi_gallery."""
    cols = ["photo_id_1"] if ids == "newest" else db.PHOTO_ID_COLS
    where = "mmsi IN (SELECT item FROM job_items WHERE job_id=:l1)" if layer1_job else "1=1"
    for col in cols:
        conn.execute(
            f"INSERT OR IGNORE INTO job_items (job_id, item) "
            f"SELECT :job, {col} FROM mmsi_gallery WHERE {col} IS NOT NULL AND {where}",
            {"job": job_id, "l1": layer1_job})
    return update_total(conn, job_id)
