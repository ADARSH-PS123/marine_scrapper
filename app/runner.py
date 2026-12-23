"""Background job runner: one job at a time (1-core VPS), in a thread inside the web process.

A job's items (MMSIs, IMOs or photo ids) live in job_items, so a job resumes where it stopped after
a restart. Fetching runs in worker threads; all database writes stay on the job thread.

Auto backoff (same as the marine-scrapper CLI): after `backoff_after` blocked answers
(403/429) in a row no new requests are sent; once the ones in flight are back the job cools
down (5, 10, 20, 40, then 60 min), resumes with the per-worker delay x1.5 (up to max_delay)
and retries the blocked items first. Stops after `max_backoffs` cool-downs in a row without
a single success.
"""

import json
import sqlite3
import threading
import time
from collections import defaultdict, deque
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from datetime import datetime, timedelta
from typing import Any, Deque, Dict, Iterator, List, Optional, Set, Tuple

from . import db, images
from .config import LOG_DIR, MAX_WORKERS
from .scraper import (Cancelled, NotFound, ProxyPool, blocked_status, now_iso, proxy_host, save_gallery,
                      save_imo_gallery, save_missing, save_photo, scrape_imo, scrape_mmsi, scrape_photo)

# job kind -> (scrape function, save function)
KINDS = {
    "layer1": (scrape_mmsi, save_gallery),
    "layer1_imo": (scrape_imo, save_imo_gallery),
    "layer2": (scrape_photo, save_photo),
    "images": (None, images.save),          # work() calls images.process with the job's options
}
LABELS = {"layer1": "MMSI", "layer1_imo": "IMO", "layer2": "photo", "images": "IMO"}

BACKOFF_BASE_S = 300      # first cool-down; doubles each time, up to BACKOFF_MAX_S
BACKOFF_MAX_S = 3600
BACKOFF_SLOWDOWN = 1.5
MAX_REQUEUES = 3          # an item blocked this many times counts as failed
MAX_FAILS_IN_ROW = 20     # non-block errors back to back: offline or broken, stop
BATCH = 400               # items read from job_items at a time
FLUSH_EVERY_S = 5         # commit at least this often
RATE_WINDOW_S = 300       # rate / ETA from the last 5 minutes


class JobRun:
    """Runs one job to completion, stop or error. Created and driven by Runner."""

    def __init__(self, runner: "Runner", row: sqlite3.Row) -> None:
        self.runner = runner
        self.job_id: int = row["id"]
        self.kind: str = row["kind"]
        self.name: str = row["name"]
        self.total: int = row["total"]
        self.workers: int = row["workers"]
        self.delay: float = row["delay"]
        self.cur_delay: float = row["delay"]
        self.use_proxies = bool(row["use_proxies"])
        self.skip_existing = bool(row["skip_existing"])
        self.skip_known_ships = bool(row["skip_known_ships"]) and row["kind"] in ("layer1_imo", "layer2")
        self.backoff_after: int = row["backoff_after"]
        self.max_backoffs: int = row["max_backoffs"]
        self.max_delay: float = row["max_delay"]
        self.options: Dict[str, Any] = {**images.DEFAULTS, **json.loads(row["options"] or "{}")}
        self.photo_for: Dict[int, Dict[str, Any]] = {}     # images: IMO -> photo to download

        self.stop = threading.Event()
        self.stop_reason = ""
        self.requeue = False          # True: leave the job queued (server shutdown), not stopped
        self.error = False            # True: stopped by a failure rule, not by the user
        self.started = time.time()
        self.detail = "starting"
        self.cooldown_until: Optional[datetime] = None

        self.counts = {"ok": 0, "failed": 0, "skipped": 0, "missing": 0}
        self.blocked_events = 0
        self.fails_in_row = self.blocked_in_row = self.backoff_level = 0
        self.need_backoff = False
        self.retry: Deque[int] = deque()
        self.requeues: Dict[int, int] = {}
        self.done_times: Deque[float] = deque()
        self.proxy_stats: Dict[str, List[Any]] = defaultdict(lambda: [0, 0, 0, None, None])
        self.last_flush = time.time()
        self._log_lock = threading.Lock()
        self._log_file = open(LOG_DIR / f"job_{self.job_id}.log", "a", encoding="utf-8", buffering=1)

    # -- logging -------------------------------------------------------------
    def log(self, msg: str, to_file: bool = True) -> None:
        line = f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}  {msg}"
        self.runner.logs.append((self.job_id, line))
        if to_file:
            with self._log_lock:
                self._log_file.write(line + "\n")

    def halt(self, reason: str, error: bool = False, requeue: bool = False) -> None:
        if not self.stop.is_set():
            self.stop_reason, self.error, self.requeue = reason, error, requeue
            self.stop.set()

    # -- status --------------------------------------------------------------
    def status(self) -> Dict[str, Any]:
        now = time.time()
        while self.done_times and self.done_times[0] < now - RATE_WINDOW_S:
            self.done_times.popleft()
        window = min(RATE_WINDOW_S, max(now - self.started, 1))
        rate = len(self.done_times) / window * 60          # items per minute
        c = self.counts
        done = c["ok"] + c["failed"] + c["skipped"] + c["missing"]
        pending = max(self.total - done, 0)
        return {
            "job_id": self.job_id, "name": self.name, "kind": self.kind,
            "state": "stopping" if self.stop.is_set() else "running",
            "detail": self.detail, "total": self.total, "done": done, "pending": pending,
            **c, "blocked_events": self.blocked_events, "retry_queue": len(self.retry),
            "workers": self.workers, "delay": round(self.cur_delay, 2),
            "use_proxies": self.use_proxies, "rate_per_min": round(rate, 1),
            "eta_s": int(pending / rate * 60) if rate > 0 else None,
            "cooldown_until": self.cooldown_until.strftime("%H:%M") if self.cooldown_until else None,
            "percent": round(done / self.total * 100, 2) if self.total else 100.0,
        }

    # -- items ---------------------------------------------------------------
    def _existing(self, conn: sqlite3.Connection, items: List[int]) -> Set[int]:
        q = ",".join("?" * len(items))
        if self.kind in db.LAYER1:
            table, key, _ = db.LAYER1[self.kind]
            rows = conn.execute(f"SELECT {key} FROM {table} WHERE {key} IN ({q})", items)
        else:
            rows = conn.execute(f"SELECT photo_id FROM photos WHERE photo_id IN ({q}) "
                                f"UNION SELECT photo_id FROM missing WHERE photo_id IN ({q})", items + items)
        return {r[0] for r in rows}

    def _known_ships(self, conn: sqlite3.Connection, items: List[int]) -> Set[int]:
        """Items whose ship (by IMO) is already in `ships`: an IMO job's IMOs, or a layer-2 job's
        photo ids whose IMO came with them from layer 1."""
        q = ",".join("?" * len(items))
        if self.kind == "layer1_imo":
            rows = conn.execute(f"SELECT DISTINCT imo FROM ships WHERE imo IN ({q})", items)
        else:
            rows = conn.execute(f"SELECT ji.item FROM job_items ji WHERE ji.job_id=? AND ji.item IN ({q}) "
                                f"AND ji.imo IS NOT NULL AND EXISTS (SELECT 1 FROM ships s WHERE s.imo = ji.imo)",
                                [self.job_id, *items])
        return {r[0] for r in rows}

    def _pending(self, conn: sqlite3.Connection) -> Iterator[int]:
        last = -1
        while True:
            items = [r[0] for r in conn.execute(
                "SELECT item FROM job_items WHERE job_id=? AND state=0 AND item>? ORDER BY item LIMIT ?",
                (self.job_id, last, BATCH))]
            if not items:
                return
            last = items[-1]
            missing: Set[int] = set()
            if self.kind == "images":
                found = images.newest_photos(conn, items)
                self.photo_for.update(found)
                missing = set(items) - set(found)
                if missing:
                    conn.executemany("UPDATE job_items SET state=? WHERE job_id=? AND item=?",
                                     [(db.ITEM_MISSING, self.job_id, i) for i in missing])
                    self.counts["missing"] += len(missing)
                skip: Set[int] = images.already_saved(conn, found, self.options) if self.skip_existing else set()
            else:
                skip = self._existing(conn, items) if self.skip_existing else set()
            if self.skip_known_ships:
                known = self._known_ships(conn, items) - skip
                if known:
                    self.log(f"Skipped {len(known)} item(s): ship with the same IMO already scraped", to_file=False)
                skip |= known
            if skip:
                conn.executemany("UPDATE job_items SET state=? WHERE job_id=? AND item=?",
                                 [(db.ITEM_SKIPPED, self.job_id, i) for i in skip])
                self.counts["skipped"] += len(skip)
            for i in items:
                if i not in skip and i not in missing:
                    yield i

    # -- work (worker threads: fetch + parse only) ----------------------------
    def work(self, item: int) -> Tuple[int, str, Any, Optional[str]]:
        if self.stop.is_set():
            return item, "cancelled", None, None
        pool = self.runner.pool if self.use_proxies else None
        log = lambda m: self.log(f"  {item}: {m}")  # noqa: E731
        try:
            if self.kind == "images":
                value, used = images.process(item, self.photo_for[item], self.options, pool, self.stop.wait, log)
            else:
                value, used = KINDS[self.kind][0](item, pool, self.stop.wait, log)
            result = (item, "ok", value, used)
        except Cancelled:
            return item, "cancelled", None, None
        except NotFound as e:
            result = (item, "miss", None, getattr(e, "proxy", None))
        except Exception as e:  # noqa: BLE001
            result = (item, "fail", e, getattr(e, "proxy", None))
        self.stop.wait(self.cur_delay)      # per-slot pause; cut short by a stop
        return result

    # -- results (job thread) -------------------------------------------------
    def handle(self, conn: sqlite3.Connection, item: int, status: str, value: Any, used: Optional[str]) -> None:
        if status == "cancelled":
            return
        via = f"[{proxy_host(used)}]"
        ps = self.proxy_stats[used] if used else None
        layer1 = self.kind in db.LAYER1
        label = LABELS.get(self.kind, "item")
        if status in ("ok", "miss"):
            if status == "ok":
                KINDS[self.kind][1](conn, value)
                state, key = db.ITEM_OK, "ok"
                if self.kind == "images":
                    self.log(f"OK    {label} {item}  photo {value['photo_id']}  "
                             f"{value['source_bytes'] // 1024} KB -> {value['bytes'] // 1024} KB  "
                             f"{value['width']}x{value['height']}  {via}", to_file=False)
                    if self.counts["ok"] % 100 == 0 and images.disk_free() < images.MIN_FREE_BYTES:
                        self.halt("less than 2 GB disk space left", error=True)
                elif layer1:
                    ids = ", ".join(map(str, value["photo_ids"])) or "-"
                    self.log(f"OK    {label} {item}  {value['ship_name'] or '-'}  {value['total_photos']} photos  "
                             f"ids: {ids}  {via}", to_file=False)
                else:
                    self.log(f"OK    {label} {item}  {value['title'] or '-'}  {via}", to_file=False)
            else:
                if self.kind != "images":
                    save_missing(conn, item)
                state, key = db.ITEM_MISSING, "missing"
                self.log(f"MISS  {label} {item}: {'image not found' if self.kind == 'images' else 'no photo with this id'}"
                         f"  {via}", to_file=False)
            if ps:
                ps[0] += 1
            self.fails_in_row = self.blocked_in_row = self.backoff_level = 0
        else:
            code = blocked_status(value) if self.backoff_after else None
            if ps:
                ps[2 if code else 1] += 1
                ps[3] = str(value)[:200]
            if code:
                self.blocked_events += 1
                self.blocked_in_row += 1
                if self.blocked_in_row >= self.backoff_after and not self.need_backoff:
                    self.need_backoff = True
                    self.log(f"{self.blocked_in_row} blocked answers in a row: no new requests, "
                             f"cooling down once the ones in flight are back")
            if code and self.requeues.get(item, 0) < MAX_REQUEUES:
                self.requeues[item] = self.requeues.get(item, 0) + 1
                self.retry.append(item)
                self.log(f"BLOCK {label} {item}: HTTP {code}, queued again "
                         f"({self.requeues[item]}/{MAX_REQUEUES})  {via}")
                return
            state, key = db.ITEM_FAILED, "failed"
            if not code:
                self.fails_in_row += 1
            self.log(f"FAIL  {label} {item}: {str(value)[:200]}  {via}")
        if ps:
            ps[4] = now_iso()
        conn.execute("UPDATE job_items SET state=? WHERE job_id=? AND item=?", (state, self.job_id, item))
        self.counts[key] += 1
        self.done_times.append(time.time())
        if self.fails_in_row >= MAX_FAILS_IN_ROW:
            self.halt(f"{self.fails_in_row} failures in a row (offline or page changed?)", error=True)

    def flush(self, conn: sqlite3.Connection) -> None:
        for url, (ok, fail, block, err, used_at) in self.proxy_stats.items():
            conn.execute("UPDATE proxies SET ok_count=ok_count+?, fail_count=fail_count+?, "
                         "block_count=block_count+?, last_error=COALESCE(?, last_error), "
                         "last_used=COALESCE(?, last_used) WHERE url=?", (ok, fail, block, err, used_at, url))
        self.proxy_stats.clear()
        conn.commit()
        self.last_flush = time.time()

    def cool_down(self, conn: sqlite3.Connection) -> None:
        self.flush(conn)
        self.backoff_level += 1
        if self.backoff_level > self.max_backoffs:
            self.halt(f"still blocked after {self.max_backoffs} cool-downs in a row", error=True)
            return
        wait_s = min(BACKOFF_BASE_S * 2 ** (self.backoff_level - 1), BACKOFF_MAX_S)
        if self.cur_delay < self.max_delay:
            self.cur_delay = min(max(self.cur_delay * BACKOFF_SLOWDOWN, 1.0), self.max_delay)
        self.cooldown_until = datetime.now() + timedelta(seconds=wait_s)
        self.detail = f"cooling down {self.backoff_level}/{self.max_backoffs} (blocked)"
        self.log(f"Blocked: cool-down {self.backoff_level}/{self.max_backoffs}, waiting {wait_s // 60} min "
                 f"(until {self.cooldown_until:%H:%M}); then {self.cur_delay:.1f}s delay per worker, "
                 f"{len(self.retry)} blocked item(s) first")
        self.stop.wait(wait_s)
        self.need_backoff = False
        self.blocked_in_row = 0
        self.cooldown_until = None
        self.detail = "running"
        if not self.stop.is_set():
            self.log("Cool-down over, resuming")

    # -- main loop -------------------------------------------------------------
    def run(self) -> None:
        conn = db.connect()
        try:
            self._run(conn)
        except Exception as e:  # noqa: BLE001
            self.log(f"Job crashed: {e!r}")
            self.halt(f"crashed: {e}", error=True)
            conn.execute("UPDATE jobs SET state='error', message=?, finished_at=? WHERE id=?",
                         (str(e)[:500], now_iso(), self.job_id))
            conn.commit()
        finally:
            conn.close()
            self._log_file.close()

    def _run(self, conn: sqlite3.Connection) -> None:
        for state, n in conn.execute("SELECT state, COUNT(*) FROM job_items WHERE job_id=? GROUP BY state",
                                     (self.job_id,)):
            key = {db.ITEM_OK: "ok", db.ITEM_FAILED: "failed", db.ITEM_SKIPPED: "skipped",
                   db.ITEM_MISSING: "missing"}.get(state)
            if key:
                self.counts[key] = n
        conn.execute("UPDATE jobs SET state='running', message=NULL, finished_at=NULL, "
                     "started_at=COALESCE(started_at, ?) WHERE id=?", (now_iso(), self.job_id))
        conn.commit()
        if self.use_proxies and not len(self.runner.pool):
            self.halt("no enabled proxies: add proxies, or edit the job and turn proxies off", error=True)
        mode = f"{len(self.runner.pool)} proxies" if self.use_proxies else "direct (no proxy)"
        self.log(f"Job {self.job_id} start: {self.kind}, {self.total} items, {self.workers} workers, "
                 f"{self.delay}s delay, {mode}, skip existing: {self.skip_existing}"
                 + (", skip ships already scraped (by IMO)" if self.skip_known_ships else ""))
        self.detail = "running"

        ex = ThreadPoolExecutor(max_workers=MAX_WORKERS, thread_name_prefix=f"job{self.job_id}")
        inflight: Set[Future] = set()
        it = self._pending(conn)
        exhausted = False
        try:
            while True:
                while not self.stop.is_set() and not self.need_backoff and len(inflight) < self.workers:
                    if self.retry:
                        inflight.add(ex.submit(self.work, self.retry.popleft()))
                        continue
                    if exhausted:
                        break
                    try:
                        item = next(it)
                    except StopIteration:
                        exhausted = True
                        break
                    inflight.add(ex.submit(self.work, item))
                if not inflight:
                    if self.need_backoff and not self.stop.is_set():
                        self.cool_down(conn)
                        continue
                    break
                finished, inflight = wait(inflight, timeout=1, return_when=FIRST_COMPLETED)
                for f in finished:
                    self.handle(conn, *f.result())
                if time.time() - self.last_flush >= FLUSH_EVERY_S:
                    self.flush(conn)
        finally:
            ex.shutdown(wait=False, cancel_futures=True)
            self.flush(conn)

        c = self.counts
        summary = f"{c['ok']} ok, {c['missing']} missing, {c['failed']} failed, {c['skipped']} skipped"
        if self.stop.is_set():
            if self.retry:
                summary += f", {len(self.retry)} blocked items left pending"
            state = "queued" if self.requeue else ("error" if self.error else "stopped")
            msg = f"{self.stop_reason}. {summary}"
        else:
            state, msg = "done", summary
        self.log(f"Job {self.job_id} {state}: {msg}")
        conn.execute("UPDATE jobs SET state=?, message=?, finished_at=? WHERE id=?",
                     (state, msg, None if state == "queued" else now_iso(), self.job_id))
        conn.commit()


class Runner:
    """Picks queued jobs oldest first and runs them one by one."""

    def __init__(self) -> None:
        self.pool = ProxyPool()
        self.current: Optional[JobRun] = None
        self.logs: Deque[Tuple[int, str]] = deque(maxlen=400)
        self.wake = threading.Event()
        self.shutting_down = threading.Event()
        self.thread: Optional[threading.Thread] = None
        self.lock = threading.Lock()

    def start(self) -> None:
        with db.session() as conn:
            # jobs that were running when the process died: run them again
            conn.execute("UPDATE jobs SET state='queued' WHERE state IN ('running', 'stopping')")
        self.reload_proxies()
        self.thread = threading.Thread(target=self._loop, name="job-runner", daemon=True)
        self.thread.start()

    def shutdown(self, timeout: float = 30) -> None:
        self.shutting_down.set()
        cur = self.current
        if cur:
            cur.halt("server shutdown, will resume on start", requeue=True)
        self.wake.set()
        if self.thread:
            self.thread.join(timeout)

    def reload_proxies(self) -> None:
        with db.session() as conn:
            urls = [r[0] for r in conn.execute("SELECT url FROM proxies WHERE enabled=1 ORDER BY id")]
        self.pool.set(urls)
        cur = self.current
        if cur and cur.use_proxies and not urls:
            cur.halt("all proxies were disabled or removed", error=True)

    def poke(self) -> None:
        self.wake.set()

    def stop_job(self, job_id: int) -> None:
        cur = self.current
        if cur and cur.job_id == job_id:
            cur.halt("stopped by user")
            cur.log("Stop requested: finishing requests in flight")
        else:
            with db.session() as conn:
                conn.execute("UPDATE jobs SET state='stopped', message='stopped before it started' "
                             "WHERE id=? AND state='queued'", (job_id,))

    def update_live(self, job_id: int, workers: int, delay: float) -> None:
        cur = self.current
        if cur and cur.job_id == job_id:
            cur.workers, cur.delay, cur.cur_delay = workers, delay, delay
            cur.log(f"Settings changed: {workers} workers, {delay}s delay")

    def status(self) -> Optional[Dict[str, Any]]:
        cur = self.current
        return cur.status() if cur else None

    def _next_job(self) -> Optional[sqlite3.Row]:
        with db.session() as conn:
            return conn.execute("SELECT * FROM jobs WHERE state='queued' ORDER BY id LIMIT 1").fetchone()

    def _loop(self) -> None:
        while not self.shutting_down.is_set():
            try:
                row = self._next_job()
            except Exception:  # noqa: BLE001 - database busy etc.: try again shortly
                row = None
            if row is None:
                self.wake.wait(5)
                self.wake.clear()
                continue
            run = JobRun(self, row)
            self.current = run
            try:
                run.run()
            finally:
                self.current = None


runner = Runner()
