"""SQLite: scraped data (same tables as marine-scrapper's ships.db) plus the app's own tables.

One database file. WAL mode, so the dashboard can read while the job thread writes.
Every thread opens its own connection with connect().
"""

import sqlite3
from contextlib import contextmanager
from typing import Iterator

from .config import DB_PATH

MAX_IDS = 4   # photo ids kept per MMSI / IMO by layer 1
PHOTO_ID_COLS = [f"photo_id_{i}" for i in range(1, MAX_IDS + 1)]

SCHEMA = f"""
-- Layer 1: MMSI -> newest photo ids (same as shipspotting_mmsi.py)
CREATE TABLE IF NOT EXISTS mmsi_gallery (
    mmsi          INTEGER PRIMARY KEY,
    imo           INTEGER,
    ship_name     TEXT,
    total_photos  INTEGER NOT NULL,
    {", ".join(f"{c} INTEGER" for c in PHOTO_ID_COLS)},
    scraped_at    TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS mmsi_gallery_imo ON mmsi_gallery(imo);

-- Layer 1 by IMO: IMO -> newest photo ids (gallery?imo=...). Same as marine-scrapper's imo_gallery
-- plus mmsi, kept last so a table brought over from there and migrated has the same column order.
CREATE TABLE IF NOT EXISTS imo_gallery (
    imo           INTEGER PRIMARY KEY,
    ship_name     TEXT,
    total_photos  INTEGER NOT NULL,
    {", ".join(f"{c} INTEGER" for c in PHOTO_ID_COLS)},
    scraped_at    TEXT NOT NULL,
    mmsi          INTEGER
);
CREATE INDEX IF NOT EXISTS imo_gallery_mmsi ON imo_gallery(mmsi);

-- Layer 2: photo id -> ship + photo details (same as shipspotting.py)
CREATE TABLE IF NOT EXISTS ships (
    ship_id             INTEGER PRIMARY KEY,
    imo                 INTEGER,
    mmsi                INTEGER,
    name                TEXT,
    call_sign           TEXT,
    status              TEXT,
    vessel_type         TEXT,
    gross_tonnage       INTEGER,
    summer_dwt          INTEGER,
    length_m            REAL,
    beam_m              REAL,
    draught_m           REAL,
    build_year          INTEGER,
    builder             TEXT,
    flag                TEXT,
    home_port           TEXT,
    class_society       TEXT,
    dual_class_society  TEXT,
    manager             TEXT,
    owner               TEXT,
    former_name         TEXT,
    last_known_flag     TEXT,
    total_photos        INTEGER,
    data_updated_at     TEXT,
    scraped_at          TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ships_imo ON ships(imo);

CREATE TABLE IF NOT EXISTS photos (
    photo_id        INTEGER PRIMARY KEY,
    ship_id         INTEGER REFERENCES ships(ship_id),
    url             TEXT NOT NULL,
    title           TEXT,
    imo             INTEGER,
    mmsi            INTEGER,
    category_id     INTEGER,
    category        TEXT,
    photographer_id INTEGER,
    photographer    TEXT,
    photo_taken     TEXT,
    uploaded_at     TEXT,
    views           INTEGER,
    likes           INTEGER,
    comments_total  INTEGER,
    width           INTEGER,
    height          INTEGER,
    image_big       TEXT,
    image_middle    TEXT,
    port            TEXT,
    main_port       TEXT,
    country         TEXT,
    location        TEXT,
    latitude        REAL,
    longitude       REAL,
    description     TEXT,
    extra_json      TEXT,
    scraped_at      TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS photos_ship_id ON photos(ship_id);
CREATE INDEX IF NOT EXISTS photos_imo     ON photos(imo);

-- Compressed ship images: DATA_DIR/images/<imo>.jpg, newest photo of the ship
CREATE TABLE IF NOT EXISTS ship_images (
    imo            INTEGER PRIMARY KEY,
    photo_id       INTEGER NOT NULL,
    photographer   TEXT,
    source_size    TEXT NOT NULL,             -- big | middle
    source_url     TEXT NOT NULL,
    source_bytes   INTEGER,
    source_width   INTEGER,
    source_height  INTEGER,
    width          INTEGER,
    height         INTEGER,
    bytes          INTEGER,
    max_width      INTEGER,
    quality        INTEGER,
    saved_at       TEXT NOT NULL,
    crop_bottom    REAL NOT NULL DEFAULT 0    -- % of the height cut off the bottom
);

CREATE TABLE IF NOT EXISTS missing (
    photo_id    INTEGER PRIMARY KEY,
    checked_at  TEXT NOT NULL
);

CREATE VIEW IF NOT EXISTS photos_full AS
SELECT p.photo_id, p.url, p.title, p.category, p.photographer, p.photo_taken, p.uploaded_at,
       p.views, p.likes, p.comments_total, p.width, p.height, p.image_big, p.image_middle,
       p.port, p.main_port, p.country, p.location, p.latitude, p.longitude, p.description,
       s.ship_id, s.name AS ship_name, COALESCE(s.imo, p.imo) AS imo, COALESCE(s.mmsi, p.mmsi) AS mmsi,
       s.call_sign, s.status, s.vessel_type, s.gross_tonnage, s.summer_dwt, s.length_m, s.beam_m,
       s.draught_m, s.build_year, s.builder, s.flag, s.home_port, s.class_society,
       s.dual_class_society, s.manager, s.owner, s.former_name, s.last_known_flag,
       s.total_photos AS ship_total_photos, p.scraped_at
FROM photos p LEFT JOIN ships s ON s.ship_id = p.ship_id;

-- App tables
CREATE TABLE IF NOT EXISTS jobs (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    kind           TEXT NOT NULL,             -- layer1 (MMSI -> photo ids) | layer1_imo (IMO -> photo ids)
                                              -- | layer2 (photo id -> details) | images (IMO -> jpg)
    name           TEXT NOT NULL,
    state          TEXT NOT NULL,             -- queued | running | stopping | stopped | done | error
    source         TEXT,                      -- where the items came from, for display
    total          INTEGER NOT NULL DEFAULT 0,
    workers        INTEGER NOT NULL,
    delay          REAL NOT NULL,
    use_proxies    INTEGER NOT NULL DEFAULT 1,
    skip_existing  INTEGER NOT NULL DEFAULT 1,
    skip_known_ships INTEGER NOT NULL DEFAULT 1,  -- IMO / layer-2 jobs: skip items whose IMO is in ships
    options        TEXT,                      -- JSON, image jobs: size, max_width, quality, crop_bottom
    backoff_after  INTEGER NOT NULL DEFAULT 5,
    max_backoffs   INTEGER NOT NULL DEFAULT 6,
    max_delay      REAL NOT NULL DEFAULT 30,
    message        TEXT,                      -- last stop reason / error
    created_at     TEXT NOT NULL,
    started_at     TEXT,
    finished_at    TEXT
);

-- One row per input item (MMSI, IMO or photo id). Lets a job resume after a restart.
CREATE TABLE IF NOT EXISTS job_items (
    job_id  INTEGER NOT NULL,
    item    INTEGER NOT NULL,
    state   INTEGER NOT NULL DEFAULT 0,       -- 0 pending, 1 ok, 2 failed, 3 skipped, 4 missing
    imo     INTEGER,                          -- layer 2: the photo's ship IMO, when fed from layer 1
    PRIMARY KEY (job_id, item)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS job_items_state ON job_items(job_id, state);

CREATE TABLE IF NOT EXISTS proxies (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    url          TEXT NOT NULL UNIQUE,
    enabled      INTEGER NOT NULL DEFAULT 1,
    ok_count     INTEGER NOT NULL DEFAULT 0,
    fail_count   INTEGER NOT NULL DEFAULT 0,
    block_count  INTEGER NOT NULL DEFAULT 0,
    last_used    TEXT,
    last_error   TEXT,
    test_result  TEXT,
    tested_at    TEXT,
    created_at   TEXT NOT NULL
);
"""

ITEM_PENDING, ITEM_OK, ITEM_FAILED, ITEM_SKIPPED, ITEM_MISSING = 0, 1, 2, 3, 4

# layer-1 job kind -> (gallery table, its key column, label)
LAYER1 = {"layer1": ("mmsi_gallery", "mmsi", "MMSI"), "layer1_imo": ("imo_gallery", "imo", "IMO")}


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA cache_size=-8000")   # ~8 MB page cache per connection: small VPS
    return conn


@contextmanager
def session() -> Iterator[sqlite3.Connection]:
    """Connection for one web request: commits on success, always closes."""
    conn = connect()
    try:
        yield conn
        conn.commit()
    finally:
        conn.close()


def _migrate(conn: sqlite3.Connection) -> None:
    """Bring tables created by older versions (or by marine-scrapper) up to SCHEMA."""
    def columns(table: str) -> set:
        return {r[1] for r in conn.execute(f"PRAGMA table_info({table})")}

    cols = columns("imo_gallery")
    if cols and "mmsi" not in cols:
        conn.execute("ALTER TABLE imo_gallery ADD COLUMN mmsi INTEGER")
    cols = columns("jobs")
    if cols and "skip_known_ships" not in cols:
        conn.execute("ALTER TABLE jobs ADD COLUMN skip_known_ships INTEGER NOT NULL DEFAULT 1")
    if cols and "options" not in cols:
        conn.execute("ALTER TABLE jobs ADD COLUMN options TEXT")
    cols = columns("ship_images")
    if cols and "crop_bottom" not in cols:
        conn.execute("ALTER TABLE ship_images ADD COLUMN crop_bottom REAL NOT NULL DEFAULT 0")
    cols = columns("job_items")
    if cols and "imo" not in cols:
        conn.execute("ALTER TABLE job_items ADD COLUMN imo INTEGER")


def init_db() -> None:
    with session() as conn:
        _migrate(conn)
        conn.executescript(SCHEMA)
