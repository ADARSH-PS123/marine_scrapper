"""ShipSpotting scraper admin panel (FastAPI).

Run:  uvicorn app.main:app --host 127.0.0.1 --port 8000   (one worker: the job runner lives in-process)
"""

import base64
import hmac
import re
import shutil
import tempfile
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.background import BackgroundTask
from starlette.middleware.sessions import SessionMiddleware

from . import db, exports, images, jobs, proxies
from .config import (ADMIN_PASSWORD, ADMIN_USER, COOKIE_SECURE, DEFAULT_DELAY, DEFAULT_WORKERS, LOG_DIR,
                     MAX_WORKERS, SECRET_KEY, TMP_DIR)
from .runner import runner
from .scraper import now_iso, safe_proxy

APP_DIR = Path(__file__).resolve().parent


@asynccontextmanager
async def lifespan(app: FastAPI):
    if not ADMIN_PASSWORD:
        raise RuntimeError("ADMIN_PASSWORD is not set: put it in .env (see .env.example)")
    db.init_db()
    for f in TMP_DIR.glob("*"):          # leftovers from an export cut short
        f.unlink(missing_ok=True)
    runner.start()
    yield
    runner.shutdown()


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
app.add_middleware(SessionMiddleware, secret_key=SECRET_KEY, session_cookie="scrapper_session",
                   max_age=7 * 24 * 3600, same_site="strict", https_only=COOKIE_SECURE)
app.mount("/static", StaticFiles(directory=APP_DIR / "static"), name="static")
templates = Jinja2Templates(directory=APP_DIR / "templates")
# job kind -> (short label for tables, long label for the job page)
templates.env.globals["KINDS"] = {
    "layer1": ("1 · MMSI → ids", "Layer 1 · MMSI → photo ids"),
    "layer1_imo": ("1 · IMO → ids", "Layer 1 · IMO → photo ids"),
    "layer2": ("2 · id → details", "Layer 2 · photo id → ship details"),
    "images": ("img · IMO → jpg", "Images · IMO → compressed jpg"),
}


# ---------------------------------------------------------------------------
# Auth + helpers
# ---------------------------------------------------------------------------
class LoginRequired(Exception):
    pass


@app.exception_handler(LoginRequired)
async def _login_required(request: Request, exc: LoginRequired):
    if request.url.path.startswith("/api/"):
        return JSONResponse({"error": "login required"}, status_code=401)
    return RedirectResponse("/login", status_code=303)


def require_login(request: Request) -> None:
    if request.session.get("user") != ADMIN_USER:
        raise LoginRequired()


def flash(request: Request, msg: str, kind: str = "ok") -> None:
    request.session.setdefault("flash", []).append([kind, msg])


def render(request: Request, name: str, **ctx: Any) -> HTMLResponse:
    messages = request.session.pop("flash", [])
    return templates.TemplateResponse(request, name, {"messages": messages, "active": name.split(".")[0], **ctx})


def back(url: str) -> RedirectResponse:
    return RedirectResponse(url, status_code=303)


def job_params(workers: int, delay: float, use_proxies: Optional[str], skip_existing: Optional[str],
               backoff_after: int, max_backoffs: int, max_delay: float,
               skip_known_ships: Optional[str] = None) -> Dict[str, Any]:
    return {
        "skip_known_ships": skip_known_ships is not None,
        "workers": max(1, min(int(workers), MAX_WORKERS)),
        "delay": max(0.0, min(float(delay), 300.0)),
        "use_proxies": use_proxies is not None,
        "skip_existing": skip_existing is not None,
        "backoff_after": max(0, int(backoff_after)),
        "max_backoffs": max(0, int(max_backoffs)),
        "max_delay": max(0.0, float(max_delay)),
    }


def save_upload(upload: UploadFile) -> Path:
    """Copy an upload to a temp file (works on Python 3.9+, any size, little RAM)."""
    fd, name = tempfile.mkstemp(dir=TMP_DIR)
    with open(fd, "wb") as out:
        shutil.copyfileobj(upload.file, out, 1024 * 1024)
    return Path(name)


STATE_KEYS = {db.ITEM_PENDING: "pending", db.ITEM_OK: "ok", db.ITEM_FAILED: "failed",
              db.ITEM_SKIPPED: "skipped", db.ITEM_MISSING: "missing"}


def item_counts(conn, job_id: Optional[int] = None) -> Dict[int, Dict[str, int]]:
    sql = "SELECT job_id, state, COUNT(*) FROM job_items {} GROUP BY job_id, state"
    rows = conn.execute(sql.format("WHERE job_id=?"), (job_id,)) if job_id else conn.execute(sql.format(""))
    out: Dict[int, Dict[str, int]] = {}
    for jid, state, n in rows:
        out.setdefault(jid, {k: 0 for k in STATE_KEYS.values()})[STATE_KEYS[state]] = n
    return out


def job_rows(conn, limit: int = 200) -> List[Dict[str, Any]]:
    counts = item_counts(conn)
    live = runner.status()
    out = []
    for r in conn.execute("SELECT * FROM jobs ORDER BY id DESC LIMIT ?", (limit,)):
        j = dict(r)
        c = counts.get(j["id"], {k: 0 for k in STATE_KEYS.values()})
        if live and live["job_id"] == j["id"]:
            c = {k: live[k] for k in ("ok", "failed", "skipped", "missing")}
            c["pending"] = live["pending"]
            j["state"] = live["state"]
        j["counts"] = c
        done = j["total"] - c["pending"]
        j["percent"] = round(done / j["total"] * 100, 1) if j["total"] else 0
        out.append(j)
    return out


def defaults() -> Dict[str, Any]:
    return {"workers": DEFAULT_WORKERS, "delay": DEFAULT_DELAY, "max_workers": MAX_WORKERS}


# ---------------------------------------------------------------------------
# Login
# ---------------------------------------------------------------------------
@app.get("/login", response_class=HTMLResponse)
def login_page(request: Request):
    return render(request, "login.html")


@app.post("/login")
def login(request: Request, username: str = Form(...), password: str = Form(...)):
    ok_user = hmac.compare_digest(username.encode(), ADMIN_USER.encode())
    ok_pass = hmac.compare_digest(password.encode(), ADMIN_PASSWORD.encode())
    if ok_user and ok_pass:
        request.session.clear()
        request.session["user"] = ADMIN_USER
        return back("/")
    time.sleep(1.5)       # slow down password guessing
    flash(request, "Wrong username or password", "error")
    return back("/login")


@app.post("/logout")
def logout(request: Request):
    request.session.clear()
    return back("/login")


# ---------------------------------------------------------------------------
# Dashboard + live status
# ---------------------------------------------------------------------------
@app.get("/", response_class=HTMLResponse)
def dashboard(request: Request):
    require_login(request)
    with db.session() as conn:
        rows = job_rows(conn, 15)
        data = exports.counts(conn)
        nproxies = conn.execute("SELECT COUNT(*), COALESCE(SUM(enabled), 0) FROM proxies").fetchone()
    return render(request, "dashboard.html", jobs=rows, data=data,
                  proxies_total=nproxies[0], proxies_enabled=nproxies[1])


@app.get("/api/status")
def api_status(request: Request, job: Optional[int] = None):
    require_login(request)
    logs = [line for jid, line in list(runner.logs) if job is None or jid == job][-150:]
    with db.session() as conn:
        queued = conn.execute("SELECT COUNT(*) FROM jobs WHERE state='queued'").fetchone()[0]
    return {"current": runner.status(), "queued": queued, "logs": logs, "proxies_active": len(runner.pool),
            "time": now_iso()}


# ---------------------------------------------------------------------------
# Jobs
# ---------------------------------------------------------------------------
@app.get("/jobs", response_class=HTMLResponse)
def jobs_page(request: Request):
    require_login(request)
    with db.session() as conn:
        rows = job_rows(conn)
        layer1_jobs = conn.execute("SELECT id, kind, name FROM jobs WHERE kind IN ('layer1', 'layer1_imo') "
                                   "ORDER BY id DESC").fetchall()
        gallery = conn.execute("SELECT COUNT(*), COUNT(photo_id_1) FROM mmsi_gallery").fetchone()
        imo_gallery = conn.execute("SELECT COUNT(*), COUNT(photo_id_1) FROM imo_gallery").fetchone()
    return render(request, "jobs.html", jobs=rows, layer1_jobs=layer1_jobs, gallery=gallery,
                  imo_gallery=imo_gallery, d=defaults())


# id_type form value -> (job kind, label, what a valid value is)
LAYER1_ID_TYPES = {
    "mmsi": ("layer1", "MMSI", "9-digit MMSIs"),
    "imo": ("layer1_imo", "IMO", "7-digit IMO numbers with a valid check digit"),
}


@app.post("/jobs/layer1")
def create_layer1(request: Request, name: str = Form(""), id_type: str = Form("mmsi"),
                  ids_text: str = Form(""),
                  file: Optional[UploadFile] = File(None), workers: int = Form(DEFAULT_WORKERS),
                  delay: float = Form(DEFAULT_DELAY), use_proxies: Optional[str] = Form(None),
                  skip_existing: Optional[str] = Form(None), backoff_after: int = Form(5),
                  max_backoffs: int = Form(6), max_delay: float = Form(30),
                  skip_known_ships: Optional[str] = Form(None)):
    require_login(request)
    kind, label, valid = LAYER1_ID_TYPES.get(id_type, LAYER1_ID_TYPES["mmsi"])
    params = job_params(workers, delay, use_proxies, skip_existing, backoff_after, max_backoffs, max_delay,
                        skip_known_ships)
    has_file = file is not None and file.filename
    if not has_file and not ids_text.strip():
        flash(request, f"Upload a CSV / text file of {label}s or paste {label}s", "error")
        return back("/jobs")
    source = file.filename if has_file else "pasted list"
    tmp = save_upload(file) if has_file else None
    try:
        with db.session() as conn:
            job_id = jobs.create_job(conn, kind, name.strip() or f"{label} list: {source}", source, params)
            total, rejected = 0, 0
            if tmp:
                with open(tmp, "rb") as f:
                    values = jobs.read_values(f, file.filename, jobs.LAYER1_COLUMNS[kind])
                    total, rejected = jobs.add_items(conn, job_id, values, kind)
            if ids_text.strip():
                values = re.split(r"[\s,;]+", re.sub(r"(?i)\b(imo|mmsi)[\s:#-]+", "", ids_text))
                total, r2 = jobs.add_items(conn, job_id, values, kind)
                rejected += r2
            if total == 0:
                conn.rollback()
                flash(request, f"No valid {valid} found ({rejected} rejected values)", "error")
                return back("/jobs")
    finally:
        if tmp:
            tmp.unlink(missing_ok=True)
    runner.poke()
    note = f", {rejected} values skipped (not {valid})" if rejected else ""
    flash(request, f"Layer-1 job {job_id} queued: {total} {label}s{note}")
    return back(f"/jobs/{job_id}")


@app.post("/jobs/layer2")
def create_layer2(request: Request, name: str = Form(""), source: str = Form("layer1_all"),
                  layer1_job_raw: str = Form("", alias="layer1_job"), ids: str = Form("newest"),
                  file: Optional[UploadFile] = File(None), workers: int = Form(DEFAULT_WORKERS),
                  delay: float = Form(DEFAULT_DELAY), use_proxies: Optional[str] = Form(None),
                  skip_existing: Optional[str] = Form(None), backoff_after: int = Form(5),
                  max_backoffs: int = Form(6), max_delay: float = Form(30),
                  skip_known_ships: Optional[str] = Form(None)):
    require_login(request)
    layer1_job = int(layer1_job_raw) if layer1_job_raw.strip().isdigit() else None
    params = job_params(workers, delay, use_proxies, skip_existing, backoff_after, max_backoffs, max_delay,
                        skip_known_ships)
    ids = "all" if ids == "all" else "newest"
    id_label = "all 4 photo ids" if ids == "all" else "newest photo id"
    tmp = None
    if source == "upload":
        if not (file is not None and file.filename):
            flash(request, "Choose a file of photo ids to upload", "error")
            return back("/jobs")
        desc = f"upload: {file.filename}"
        tmp = save_upload(file)
    elif source == "layer1_job":
        if not layer1_job:
            flash(request, "Choose the layer-1 job to feed", "error")
            return back("/jobs")
        with db.session() as conn:
            row = conn.execute("SELECT kind FROM jobs WHERE id=?", (layer1_job,)).fetchone()
        if not row or row["kind"] not in db.LAYER1:
            flash(request, f"Job {layer1_job} is not a layer-1 job", "error")
            return back("/jobs")
        desc = f"layer-1 job {layer1_job}, {id_label} per {db.LAYER1[row['kind']][2]}"
    else:
        desc = f"all layer-1 results, {id_label} per MMSI / IMO"
    try:
        with db.session() as conn:
            job_id = jobs.create_job(conn, "layer2", name.strip() or f"Photo details: {desc}", desc, params)
            rejected = 0
            if tmp:
                with open(tmp, "rb") as f:
                    total, rejected = jobs.add_items(conn, job_id, jobs.read_values(f, file.filename, "photo_id"),
                                                     "layer2")
            else:
                total = jobs.add_layer2_from_layer1(conn, job_id, ids,
                                                    layer1_job if source == "layer1_job" else None)
            if total == 0:
                conn.rollback()
                flash(request, "No photo ids found to scrape (run layer 1 first?)", "error")
                return back("/jobs")
    finally:
        if tmp:
            tmp.unlink(missing_ok=True)
    runner.poke()
    note = f", {rejected} values skipped (not photo ids)" if rejected else ""
    flash(request, f"Layer-2 job {job_id} queued: {total} photo ids{note}")
    return back(f"/jobs/{job_id}")


def get_job(conn, job_id: int) -> Dict[str, Any]:
    row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
    if not row:
        raise HTTPException(404, "job not found")
    return dict(row)


@app.get("/jobs/{job_id}", response_class=HTMLResponse)
def job_detail(request: Request, job_id: int):
    require_login(request)
    with db.session() as conn:
        job = get_job(conn, job_id)
        counts = item_counts(conn, job_id).get(job_id, {k: 0 for k in STATE_KEYS.values()})
        layer2_children = conn.execute("SELECT id, name, state FROM jobs WHERE kind='layer2' AND source LIKE ? "
                                       "ORDER BY id DESC", (f"layer-1 job {job_id},%",)).fetchall()
    log_file = LOG_DIR / f"job_{job_id}.log"
    log_tail: List[str] = []
    if log_file.exists():
        with open(log_file, "rb") as f:
            f.seek(0, 2)
            f.seek(max(f.tell() - 30_000, 0))
            log_tail = f.read().decode("utf-8", "replace").splitlines()[-150:]
    return render(request, "job.html", job=job, counts=counts, log_tail=log_tail,
                  children=layer2_children, d=defaults(), datasets=exports.DATASETS, formats=exports.FORMATS)


@app.post("/jobs/{job_id}/stop")
def job_stop(request: Request, job_id: int):
    require_login(request)
    runner.stop_job(job_id)
    flash(request, f"Stopping job {job_id}: requests in flight finish first")
    return back(f"/jobs/{job_id}")


@app.post("/jobs/{job_id}/resume")
def job_resume(request: Request, job_id: int):
    require_login(request)
    with db.session() as conn:
        n = conn.execute("UPDATE jobs SET state='queued', message=NULL WHERE id=? AND state IN "
                         "('stopped', 'error', 'done')", (job_id,)).rowcount
    runner.poke()
    flash(request, f"Job {job_id} queued again" if n else "Job is already queued or running",
          "ok" if n else "error")
    return back(f"/jobs/{job_id}")


@app.post("/jobs/{job_id}/retry-failed")
def job_retry_failed(request: Request, job_id: int):
    require_login(request)
    cur = runner.current
    if cur and cur.job_id == job_id:
        flash(request, "Stop the job first", "error")
        return back(f"/jobs/{job_id}")
    with db.session() as conn:
        n = conn.execute("UPDATE job_items SET state=0 WHERE job_id=? AND state=?",
                         (job_id, db.ITEM_FAILED)).rowcount
        if n:
            conn.execute("UPDATE jobs SET state='queued', message=NULL WHERE id=? AND state != 'running'", (job_id,))
    runner.poke()
    flash(request, f"{n} failed items set to pending, job queued" if n else "No failed items")
    return back(f"/jobs/{job_id}")


@app.post("/jobs/{job_id}/settings")
def job_settings(request: Request, job_id: int, workers: int = Form(...), delay: float = Form(...),
                 use_proxies: Optional[str] = Form(None), skip_existing: Optional[str] = Form(None),
                 backoff_after: int = Form(5), max_backoffs: int = Form(6), max_delay: float = Form(30),
                 skip_known_ships: Optional[str] = Form(None)):
    require_login(request)
    p = job_params(workers, delay, use_proxies, skip_existing, backoff_after, max_backoffs, max_delay,
                   skip_known_ships)
    with db.session() as conn:
        conn.execute("UPDATE jobs SET workers=?, delay=?, use_proxies=?, skip_existing=?, skip_known_ships=?, "
                     "backoff_after=?, max_backoffs=?, max_delay=? WHERE id=?",
                     (p["workers"], p["delay"], int(p["use_proxies"]), int(p["skip_existing"]),
                      int(p["skip_known_ships"]), p["backoff_after"], p["max_backoffs"], p["max_delay"], job_id))
    runner.update_live(job_id, p["workers"], p["delay"])
    running = runner.current is not None and runner.current.job_id == job_id
    flash(request, "Saved. Workers and delay apply now; other settings on the next start" if running
          else "Settings saved")
    return back(f"/jobs/{job_id}")


@app.post("/jobs/{job_id}/delete")
def job_delete(request: Request, job_id: int):
    require_login(request)
    cur = runner.current
    if cur and cur.job_id == job_id:
        flash(request, "Stop the job before deleting it", "error")
        return back(f"/jobs/{job_id}")
    with db.session() as conn:
        conn.execute("DELETE FROM job_items WHERE job_id=?", (job_id,))
        conn.execute("DELETE FROM jobs WHERE id=?", (job_id,))
    (LOG_DIR / f"job_{job_id}.log").unlink(missing_ok=True)
    flash(request, f"Job {job_id} deleted (scraped data is kept)")
    return back("/jobs")


@app.get("/jobs/{job_id}/log")
def job_log(request: Request, job_id: int):
    require_login(request)
    path = LOG_DIR / f"job_{job_id}.log"
    if not path.exists():
        raise HTTPException(404, "no log yet")
    return FileResponse(path, media_type="text/plain", filename=f"job_{job_id}.log")


@app.get("/jobs/{job_id}/items")
def job_items_export(request: Request, job_id: int, state: str = "failed"):
    """Item list of a job by state (e.g. the failed MMSIs) as a text file, one per line."""
    require_login(request)
    code = {v: k for k, v in STATE_KEYS.items()}.get(state)
    if code is None:
        raise HTTPException(400, "unknown state")

    def gen():
        conn = db.connect()
        try:
            cur = conn.execute("SELECT item FROM job_items WHERE job_id=? AND state=? ORDER BY item", (job_id, code))
            while True:
                rows = cur.fetchmany(5000)
                if not rows:
                    break
                yield "".join(f"{r[0]}\n" for r in rows).encode()
        finally:
            conn.close()

    return StreamingResponse(gen(), media_type="text/plain",
                             headers={"Content-Disposition": f'attachment; filename="job{job_id}_{state}.txt"'})


# ---------------------------------------------------------------------------
# Proxies
# ---------------------------------------------------------------------------
@app.get("/proxies", response_class=HTMLResponse)
def proxies_page(request: Request):
    require_login(request)
    with db.session() as conn:
        rows = [dict(r) for r in conn.execute("SELECT * FROM proxies ORDER BY id")]
    for r in rows:
        r["display"] = safe_proxy(r["url"])
        total = r["ok_count"] + r["fail_count"] + r["block_count"]
        r["ok_rate"] = round(r["ok_count"] / total * 100) if total else None
    return render(request, "proxies.html", proxies=rows)


@app.post("/proxies/add")
def proxies_add(request: Request, text: str = Form(...), scheme: str = Form("http")):
    require_login(request)
    scheme = scheme if scheme in ("http", "https", "socks5h", "socks5", "socks4a") else "http"
    good, bad = proxies.parse_list(text, scheme)
    added = 0
    with db.session() as conn:
        for url in good:
            added += conn.execute("INSERT OR IGNORE INTO proxies (url, created_at) VALUES (?, ?)",
                                  (url, now_iso())).rowcount
    runner.reload_proxies()
    msg = f"Added {added} proxies ({len(good) - added} already in the list)"
    if bad:
        msg += f"; could not read {len(bad)} line(s), e.g. {bad[0]!r}"
    flash(request, msg, "error" if bad and not added else "ok")
    return back("/proxies")


@app.post("/proxies/{proxy_id}/toggle")
def proxy_toggle(request: Request, proxy_id: int):
    require_login(request)
    with db.session() as conn:
        conn.execute("UPDATE proxies SET enabled = 1 - enabled WHERE id=?", (proxy_id,))
    runner.reload_proxies()
    return back("/proxies")


@app.post("/proxies/{proxy_id}/delete")
def proxy_delete(request: Request, proxy_id: int):
    require_login(request)
    with db.session() as conn:
        conn.execute("DELETE FROM proxies WHERE id=?", (proxy_id,))
    runner.reload_proxies()
    return back("/proxies")


def _store_tests(results: Dict[str, Dict[str, object]], disable_failed: bool) -> int:
    failed = 0
    with db.session() as conn:
        for url, res in results.items():
            conn.execute("UPDATE proxies SET test_result=?, tested_at=? WHERE url=?",
                         (proxies.describe(res), now_iso(), url))
            if not res.get("ok"):
                failed += 1
                if disable_failed:
                    conn.execute("UPDATE proxies SET enabled=0 WHERE url=?", (url,))
    return failed


@app.post("/proxies/{proxy_id}/test")
def proxy_test(request: Request, proxy_id: int):
    require_login(request)
    with db.session() as conn:
        row = conn.execute("SELECT url FROM proxies WHERE id=?", (proxy_id,)).fetchone()
    if row:
        _store_tests({row[0]: proxies.test_proxy(row[0])}, False)
    return back("/proxies")


@app.post("/proxies/bulk")
def proxies_bulk(request: Request, action: str = Form(...)):
    require_login(request)
    with db.session() as conn:
        if action == "enable_all":
            conn.execute("UPDATE proxies SET enabled=1")
        elif action == "disable_all":
            conn.execute("UPDATE proxies SET enabled=0")
        elif action == "delete_disabled":
            conn.execute("DELETE FROM proxies WHERE enabled=0")
        elif action == "delete_all":
            conn.execute("DELETE FROM proxies")
        elif action == "reset_stats":
            conn.execute("UPDATE proxies SET ok_count=0, fail_count=0, block_count=0, last_error=NULL")
        urls = [r[0] for r in conn.execute("SELECT url FROM proxies WHERE enabled=1")] \
            if action in ("test_all", "test_disable") else []
    if urls:
        failed = _store_tests(proxies.test_many(urls), disable_failed=action == "test_disable")
        flash(request, f"Tested {len(urls)} proxies: {len(urls) - failed} OK, {failed} failed"
              + (" (failed ones disabled)" if action == "test_disable" and failed else ""))
    runner.reload_proxies()
    return back("/proxies")


# ---------------------------------------------------------------------------
# Data + exports
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# Images
# ---------------------------------------------------------------------------
def _human(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(n) < 1024 or unit == "TB":
            return f"{n:.0f} {unit}" if unit in ("B", "KB") else f"{n:.1f} {unit}"
        n /= 1024
    return str(n)


templates.env.filters["human"] = _human


@app.get("/images", response_class=HTMLResponse)
def images_page(request: Request):
    require_login(request)
    with db.session() as conn:
        st = images.stats(conn)
        recent = images.recent(conn)
        source_jobs = conn.execute("SELECT id, kind, name FROM jobs ORDER BY id DESC").fetchall()
        img_jobs = [j for j in job_rows(conn) if j["kind"] == "images"][:10]
    return render(request, "images.html", st=st, recent=recent, source_jobs=source_jobs, img_jobs=img_jobs,
                  sizes=images.SIZES, widths=images.WIDTHS, o=images.DEFAULTS, d=defaults(),
                  qmin=images.MIN_QUALITY, qmax=images.MAX_QUALITY, cmax=images.MAX_CROP)


@app.post("/images/jobs")
def create_images_job(request: Request, scope: str = Form("all"), name: str = Form(""),
                      size: str = Form("big"), max_width: int = Form(1280), quality: int = Form(75),
                      crop_bottom: float = Form(0), ids_text: str = Form(""), source_job_raw: str = Form("", alias="source_job"),
                      file: Optional[UploadFile] = File(None), workers: int = Form(DEFAULT_WORKERS),
                      delay: float = Form(DEFAULT_DELAY), use_proxies: Optional[str] = Form(None),
                      skip_existing: Optional[str] = Form(None), backoff_after: int = Form(5),
                      max_backoffs: int = Form(6), max_delay: float = Form(30)):
    require_login(request)
    opts = images.clean_options(size, max_width, quality, crop_bottom)
    params = job_params(workers, delay, use_proxies, skip_existing, backoff_after, max_backoffs, max_delay)
    source_job = int(source_job_raw) if source_job_raw.strip().isdigit() else None
    has_file = file is not None and file.filename
    if scope == "all":
        desc = "all ships with a photo"
    elif scope == "job":
        if not source_job:
            flash(request, "Choose the job whose ships to use", "error")
            return back("/images")
        desc = f"ships of job {source_job}"
    else:
        if not has_file and not ids_text.strip():
            flash(request, "Paste IMO numbers or upload a file of them", "error")
            return back("/images")
        desc = file.filename if has_file else "pasted IMO list"
    tmp = save_upload(file) if scope == "list" and has_file else None
    rejected = 0
    try:
        with db.session() as conn:
            job_id = jobs.create_job(conn, "images", name.strip() or f"Images: {desc} ({images.describe(opts)})",
                                     f"{desc}; {images.describe(opts)}", params, opts)
            if scope == "all":
                images.add_all_imos(conn, job_id)
            elif scope == "job":
                images.add_job_imos(conn, job_id, source_job)
            else:
                if tmp:
                    with open(tmp, "rb") as fh:
                        _, rejected = jobs.add_items(conn, job_id, jobs.read_values(
                            fh, file.filename, jobs.LAYER1_COLUMNS["layer1_imo"]), "layer1_imo")
                if ids_text.strip():
                    values = re.split(r"[\s,;]+", re.sub(r"(?i)\bimo[\s:#-]+", "", ids_text))
                    _, r2 = jobs.add_items(conn, job_id, values, "layer1_imo")
                    rejected += r2
            total = jobs.update_total(conn, job_id)
            if total == 0:
                conn.rollback()
                flash(request, "No ships to fetch images for (no valid IMOs, or no scraped photos yet)", "error")
                return back("/images")
    finally:
        if tmp:
            tmp.unlink(missing_ok=True)
    runner.poke()
    note = f", {rejected} values skipped (not valid IMO numbers)" if rejected else ""
    flash(request, f"Image job {job_id} queued: {total:,} ships, {images.describe(opts)}{note}")
    return back(f"/jobs/{job_id}")


@app.post("/images/preview")
def images_preview(request: Request, imo: str = Form(""), size: str = Form("big"),
                   max_width: int = Form(1280), quality: int = Form(75), crop_bottom: float = Form(0),
                   use_proxies: Optional[str] = Form(None)):
    """Download + compress one ship's image without saving it, to try compression settings."""
    require_login(request)
    opts = images.clean_options(size, max_width, quality, crop_bottom)
    imo_n = int(re.sub(r"(?i)^\s*imo[\s:#-]*", "", imo)) if re.fullmatch(r"(?i)\s*(imo[\s:#-]*)?\d{7}\s*", imo) else None
    if imo.strip() and imo_n is None:
        return JSONResponse({"error": "enter a 7-digit IMO number, or leave empty for a random ship"}, 400)
    pool = runner.pool if use_proxies is not None and len(runner.pool) else None
    try:
        with db.session() as conn:
            r = images.preview(conn, imo_n, opts, pool)
            total_ships = conn.execute(f"SELECT COUNT(*) FROM ({images.ALL_IMOS_SQL})").fetchone()[0]
    except ValueError as e:
        return JSONResponse({"error": str(e)}, 404)
    except Exception as e:  # noqa: BLE001
        return JSONResponse({"error": f"download failed: {str(e)[:200]}"}, 502)
    jpeg = r.pop("jpeg")
    r.update(data_url="data:image/jpeg;base64," + base64.b64encode(jpeg).decode(), options=opts,
             total_ships=total_ships, saved_pct=round(100 - r["bytes"] / r["source_bytes"] * 100, 1),
             est_total=_human(r["bytes"] * total_ships), est_download=_human(r["source_bytes"] * total_ships),
             bytes_h=_human(r["bytes"]), source_bytes_h=_human(r["source_bytes"]))
    return r


@app.get("/images/{imo:int}.jpg")
def image_file(imo: int):
    """Public: the saved image of a ship, by IMO. No login, so other apps can load it."""
    path = images.image_path(imo)
    if not path.is_file():
        raise HTTPException(404, "no image for this IMO")
    return FileResponse(path, media_type="image/jpeg", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/data", response_class=HTMLResponse)
def data_page(request: Request, dataset: str = "layer1", q: str = ""):
    require_login(request)
    dataset = dataset if dataset in ("layer1", "layer1_imo", "layer2", "ships") else "layer1"
    with db.session() as conn:
        cols, rows = exports.preview(conn, dataset, q)
        counts = exports.counts(conn)
    return render(request, "data.html", dataset=dataset, q=q, cols=cols, rows=rows, counts=counts)


@app.get("/exports", response_class=HTMLResponse)
def exports_page(request: Request):
    require_login(request)
    with db.session() as conn:
        job_list = conn.execute("SELECT id, kind, name FROM jobs ORDER BY id DESC").fetchall()
        counts = exports.counts(conn)
    return render(request, "exports.html", datasets=exports.DATASETS, formats=exports.FORMATS,
                  jobs=job_list, counts=counts)


@app.get("/export")
def export(request: Request, dataset: str = "layer1", fmt: str = "csv", job: Optional[str] = None):
    require_login(request)
    job_id = int(job) if job and job.isdigit() else None
    if fmt not in exports.FORMATS:
        raise HTTPException(400, "unknown format")
    try:
        exports.check(dataset, job_id)
        if fmt == "xlsx":
            path = exports.write_xlsx(dataset, job_id)
            return FileResponse(path, filename=exports.filename(dataset, job_id, "xlsx"),
                                media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                                background=BackgroundTask(path.unlink, missing_ok=True))
    except exports.ExportError as e:
        flash(request, str(e), "error")
        return back("/exports")
    media = {"csv": "text/csv; charset=utf-8", "jsonl": "application/x-ndjson", "json": "application/json"}[fmt]
    name = exports.filename(dataset, job_id, fmt)
    return StreamingResponse(exports.stream_rows(dataset, job_id, fmt), media_type=media,
                             headers={"Content-Disposition": f'attachment; filename="{name}"'})


@app.get("/export/sqlite")
def export_sqlite(request: Request):
    require_login(request)
    path = exports.write_sqlite()
    return FileResponse(path, filename=exports.filename("ships_data", None, "db"),
                        media_type="application/vnd.sqlite3",
                        background=BackgroundTask(path.unlink, missing_ok=True))


@app.get("/healthz")
def healthz():
    return {"ok": True}
