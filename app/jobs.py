"""Creating jobs: parse uploaded MMSI / IMO / photo id lists, or feed layer-1 results to layer 2."""

import csv
import io
import json
import re
import sqlite3
from typing import Any, BinaryIO, Dict, Iterable, Iterator, List, Optional, Sequence, Tuple, Union

from . import db
from .scraper import now_iso, parse_imo, parse_mmsi

INSERT_BATCH = 5000
# CSV header names looked for, per layer-1 kind (case-insensitive)
LAYER1_COLUMNS = {
    "layer1": ("mmsi", "mmsi_no", "mmsi_number", "mmsi number"),
    "layer1_imo": ("imo", "imo_no", "imo_number", "imo number", "imo no", "imo no."),
}


def _text_lines(f: BinaryIO) -> Iterator[str]:
    """Decode an uploaded file line by line without loading it all into memory."""
    yield from io.TextIOWrapper(f, encoding="utf-8-sig", errors="replace", newline="")


def read_values(f: BinaryIO, filename: str, column: Union[str, Sequence[str]]) -> Iterator[str]:
    """Values from an upload: a CSV with a `column` header (case-insensitive; several names may be
    given, the first found wins; else the first column), or plain text with one value per line
    (# comments ok)."""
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
    wanted = [column] if isinstance(column, str) else list(column)
    found = next((c for c in wanted if c in names), None)
    if found is not None:
        idx = names.index(found)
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


def create_job(conn: sqlite3.Connection, kind: str, name: str, source: str, params: Dict[str, Any],
               options: Optional[Dict[str, Any]] = None) -> int:
    cur = conn.execute(
        "INSERT INTO jobs (kind, name, state, source, workers, delay, use_proxies, skip_existing, "
        "skip_known_ships, backoff_after, max_backoffs, max_delay, created_at, options) "
        "VALUES (?, ?, 'queued', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (kind, name, source, params["workers"], params["delay"], int(params["use_proxies"]),
         int(params["skip_existing"]), int(params["skip_known_ships"]),
         params["backoff_after"], params["max_backoffs"],
         params["max_delay"], now_iso(), json.dumps(options) if options else None))
    return int(cur.lastrowid)


def add_items(conn: sqlite3.Connection, job_id: int, values: Iterable[str], kind: str) -> Tuple[int, int]:
    """Insert parsed items (deduplicated). Returns (added, rejected)."""
    parse = {"layer1": parse_mmsi, "layer1_imo": parse_imo}.get(kind, parse_photo_id)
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
    """Photo ids from layer-1 results: ids='newest' (photo_id_1) or 'all' (photo_id_1..4).
    layer1_job: only the MMSIs / IMOs of that layer-1 job (mmsi_gallery or imo_gallery, by the
    job's kind); None = every row of both mmsi_gallery and imo_gallery.
    Each item keeps its ship's IMO (job_items.imo) so the runner can skip ships already scraped."""
    cols = ["photo_id_1"] if ids == "newest" else db.PHOTO_ID_COLS
    if layer1_job:
        row = conn.execute("SELECT kind FROM jobs WHERE id=?", (layer1_job,)).fetchone()
        if not row or row["kind"] not in db.LAYER1:
            return update_total(conn, job_id)
        table, key, _ = db.LAYER1[row["kind"]]
        sources = [(table, f"{key} IN (SELECT item FROM job_items WHERE job_id=:l1)")]
    else:
        sources = [(table, "1=1") for table, _, _ in db.LAYER1.values()]
    for table, where in sources:
        for col in cols:
            conn.execute(
                f"INSERT OR IGNORE INTO job_items (job_id, item, imo) "
                f"SELECT :job, {col}, imo FROM {table} WHERE {col} IS NOT NULL AND {where}",
                {"job": job_id, "l1": layer1_job})
    return update_total(conn, job_id)
