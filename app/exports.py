"""Exports: CSV, JSON Lines, JSON, Excel and SQLite, streamed or written to a temp file
so a big table never has to fit in RAM."""

import csv
import io
import json
import sqlite3
import tempfile
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple

from . import db
from .config import TMP_DIR

# dataset -> (title, SQL, job kind its job filter takes, filter clause)
DATASETS: Dict[str, Tuple[str, str, str, str]] = {
    "layer1": (
        "Layer 1: MMSI → photo ids (mmsi_gallery)",
        "SELECT * FROM mmsi_gallery {where} ORDER BY mmsi",
        "layer1", "WHERE mmsi IN (SELECT item FROM job_items WHERE job_id=:job)",
    ),
    "layer1_imo": (
        "Layer 1: IMO → photo ids (imo_gallery)",
        "SELECT * FROM imo_gallery {where} ORDER BY imo",
        "layer1_imo", "WHERE imo IN (SELECT item FROM job_items WHERE job_id=:job)",
    ),
    "layer2": (
        "Layer 2: photo + ship details (photos_full)",
        "SELECT * FROM photos_full {where} ORDER BY photo_id",
        "layer2", "WHERE photo_id IN (SELECT item FROM job_items WHERE job_id=:job)",
    ),
    "ships": (
        "Layer 2: ships only (one row per ship)",
        "SELECT * FROM ships {where} ORDER BY ship_id",
        "layer2", "WHERE ship_id IN (SELECT ship_id FROM photos WHERE photo_id IN "
                  "(SELECT item FROM job_items WHERE job_id=:job))",
    ),
    "combined": (
        "Combined: every MMSI with the details of its newest photo",
        "SELECT g.mmsi AS input_mmsi, g.total_photos AS mmsi_total_photos, g.photo_id_1, g.photo_id_2, "
        "g.photo_id_3, g.photo_id_4, g.scraped_at AS layer1_scraped_at, f.* "
        "FROM mmsi_gallery g LEFT JOIN photos_full f ON f.photo_id = g.photo_id_1 {where} ORDER BY g.mmsi",
        "layer1", "WHERE g.mmsi IN (SELECT item FROM job_items WHERE job_id=:job)",
    ),
    "combined_imo": (
        "Combined: every IMO with the details of its newest photo",
        "SELECT g.imo AS input_imo, g.total_photos AS imo_total_photos, g.photo_id_1, g.photo_id_2, "
        "g.photo_id_3, g.photo_id_4, g.scraped_at AS layer1_scraped_at, f.* "
        "FROM imo_gallery g LEFT JOIN photos_full f ON f.photo_id = g.photo_id_1 {where} ORDER BY g.imo",
        "layer1_imo", "WHERE g.imo IN (SELECT item FROM job_items WHERE job_id=:job)",
    ),
    "images": (
        "Images: saved ship images (ship_images), with photographer credit",
        "SELECT '/images/' || imo || '.jpg' AS path, * FROM ship_images {where} ORDER BY imo",
        "images", "WHERE imo IN (SELECT item FROM job_items WHERE job_id=:job)",
    ),
}
FORMATS = {"csv": "CSV", "xlsx": "Excel (.xlsx)", "jsonl": "JSON Lines", "json": "JSON"}
XLSX_MAX_ROWS = 1_048_575
CHUNK_ROWS = 500


class ExportError(Exception):
    pass


def _query(conn: sqlite3.Connection, dataset: str, job: Optional[int]) -> sqlite3.Cursor:
    if dataset not in DATASETS:
        raise ExportError(f"unknown dataset {dataset!r}")
    _, sql, kind, clause = DATASETS[dataset]
    if job:
        row = conn.execute("SELECT kind FROM jobs WHERE id=?", (job,)).fetchone()
        if not row:
            raise ExportError(f"job {job} not found")
        if row["kind"] != kind:
            raise ExportError(f"dataset '{dataset}' can only be filtered by a {kind} job; "
                              f"job {job} is {row['kind']}")
    cur = conn.cursor()
    cur.row_factory = None   # plain tuples: faster and smaller than sqlite3.Row
    return cur.execute(sql.format(where=clause if job else ""), {"job": job})


def filename(dataset: str, job: Optional[int], ext: str) -> str:
    stamp = datetime.now().strftime("%Y%m%d_%H%M")
    return f"{dataset}{f'_job{job}' if job else ''}_{stamp}.{ext}"


def check(dataset: str, job: Optional[int]) -> None:
    """Raise ExportError early (before a streaming response starts) for bad arguments."""
    conn = db.connect()
    try:
        _query(conn, dataset, job).close()
    finally:
        conn.close()


def stream_rows(dataset: str, job: Optional[int], fmt: str) -> Iterator[bytes]:
    """CSV / JSON Lines / JSON, generated chunk by chunk from a cursor."""
    conn = db.connect()
    try:
        cur = _query(conn, dataset, job)
        cols = [c[0] for c in cur.description]
        buf = io.StringIO()
        if fmt == "csv":
            buf.write("﻿")                 # BOM so Excel reads UTF-8 names correctly
            w = csv.writer(buf)
            w.writerow(cols)
            while True:
                rows = cur.fetchmany(CHUNK_ROWS)
                if not rows:
                    break
                w.writerows(rows)
                yield buf.getvalue().encode("utf-8")
                buf.seek(0)
                buf.truncate()
            yield buf.getvalue().encode("utf-8")
        else:
            first = True
            if fmt == "json":
                yield b"[\n"
            while True:
                rows = cur.fetchmany(CHUNK_ROWS)
                if not rows:
                    break
                for r in rows:
                    line = json.dumps(dict(zip(cols, r)), ensure_ascii=False)
                    if fmt == "json":
                        buf.write(("" if first else ",\n") + line)
                    else:
                        buf.write(line + "\n")
                    first = False
                yield buf.getvalue().encode("utf-8")
                buf.seek(0)
                buf.truncate()
            if fmt == "json":
                yield b"\n]\n"
    finally:
        conn.close()


def write_xlsx(dataset: str, job: Optional[int]) -> Path:
    from openpyxl import Workbook   # imported here: only loaded when someone exports Excel

    conn = db.connect()
    path = Path(tempfile.mkstemp(suffix=".xlsx", dir=TMP_DIR)[1])
    try:
        cur = _query(conn, dataset, job)
        wb = Workbook(write_only=True)
        ws = wb.create_sheet(dataset[:31])
        ws.append([c[0] for c in cur.description])
        n = 0
        while True:
            rows = cur.fetchmany(CHUNK_ROWS)
            if not rows:
                break
            n += len(rows)
            if n > XLSX_MAX_ROWS:
                raise ExportError(f"more than {XLSX_MAX_ROWS:,} rows: too many for one Excel sheet, "
                                  f"export CSV instead (or filter by job)")
            for r in rows:
                ws.append(list(r))
        wb.save(path)
        return path
    except BaseException:
        path.unlink(missing_ok=True)
        raise
    finally:
        conn.close()


DATA_TABLES = ["mmsi_gallery", "imo_gallery", "ships", "photos", "missing", "ship_images"]


def write_sqlite() -> Path:
    """Copy of the scraped-data tables (not jobs or proxies: those hold proxy passwords)."""
    path = Path(tempfile.mkstemp(suffix=".db", dir=TMP_DIR)[1])
    path.unlink()
    out = sqlite3.connect(path)
    try:
        data_schema = db.SCHEMA.split("-- App tables", 1)[0]
        out.executescript(data_schema)
        out.execute("ATTACH DATABASE ? AS src", (str(db.DB_PATH),))
        for t in DATA_TABLES:
            out.execute(f"INSERT INTO main.{t} SELECT * FROM src.{t}")
        out.commit()
        out.execute("DETACH DATABASE src")
        return path
    except BaseException:
        out.close()
        path.unlink(missing_ok=True)
        raise
    finally:
        out.close()


def counts(conn: sqlite3.Connection) -> Dict[str, int]:
    out = {}
    for t in DATA_TABLES:
        out[t] = conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
    return out


def preview(conn: sqlite3.Connection, dataset: str, search: str = "", limit: int = 50) -> Tuple[List[str], List[Any]]:
    """Latest rows of a dataset for the Data page; `search` matches MMSI, IMO, photo id or name."""
    if dataset == "layer1":
        sql = "SELECT * FROM mmsi_gallery"
        where = "mmsi = :n OR imo = :n OR photo_id_1 = :n OR ship_name LIKE :s"
        order = "scraped_at DESC"
    elif dataset == "layer1_imo":
        sql = "SELECT * FROM imo_gallery"
        where = "imo = :n OR mmsi = :n OR photo_id_1 = :n OR ship_name LIKE :s"
        order = "scraped_at DESC"
    elif dataset == "ships":
        sql = "SELECT * FROM ships"
        where = "ship_id = :n OR imo = :n OR mmsi = :n OR name LIKE :s"
        order = "scraped_at DESC"
    else:
        sql = "SELECT * FROM photos_full"
        where = "photo_id = :n OR imo = :n OR mmsi = :n OR ship_name LIKE :s OR title LIKE :s"
        order = "scraped_at DESC"
    params: Dict[str, Any] = {"n": int(search) if search.strip().isdigit() else -1, "s": f"%{search.strip()}%"}
    q = f"{sql} {'WHERE ' + where if search.strip() else ''} ORDER BY {order} LIMIT {int(limit)}"
    cur = conn.execute(q, params)
    return [c[0] for c in cur.description], cur.fetchall()
