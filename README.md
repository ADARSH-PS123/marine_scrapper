# ShipSpotting scraper panel

Web admin panel that runs the ShipSpotting scrapers on a small VPS (1 GB RAM, 1 core) and exports the results.

- **Layer 1: MMSI → photo ids.** Upload a CSV of MMSIs. For each MMSI it stores the photo count and the 4 newest photo ids (`mmsi_gallery` table).
- **Layer 1 by IMO: IMO → photo ids.** Same, from a CSV of IMO numbers (pick "IMO number" on the form). Stored in `imo_gallery` (imo, mmsi, ship_name, total_photos, photo_id_1..4); feeds layer 2 the same way.
- **Layer 2: photo id → ship details.** Feed it layer-1 results (newest id per MMSI, or all 4) or a file of photo ids. For each photo it stores the photo and its ship: IMO, MMSI, type, tonnage, flag, owner and more (`photos`, `ships`, view `photos_full`).
- **Dashboard:** live status of the running job (progress, rate, time left, blocks and cool-downs, live log), plus stop, resume, retry failed, and changing workers or delay while a job runs.
- **Proxies:** paste proxies in any common format, turn each one on or off, test it (exit IP and whether ShipSpotting answers), and see ok/failed/blocked counts per proxy.
- **Images:** the Images page downloads the newest photo of each ship (by IMO), resizes and compresses it (download size, max width, JPEG quality and an optional crop of the bottom of the image, with a live preview and a size estimate) and saves it as `data/images/<imo>.jpg`, served without login at `/images/<imo>.jpg`. **Automate all ships** queues one background job for every ship with a known photo; re-running it only fetches new ships, newer photos, or everything when the settings changed. Images keep the photographer's watermark unless the crop cuts it off; the photographer's name is stored in `ship_images`.
- **Exports:** layer 1 (MMSI or IMO), layer 2, ships, or combined (each MMSI / IMO next to the details of its newest photo), as CSV, Excel, JSON Lines or JSON. Filter by job. Download the whole SQLite database.

One process holds both the web app (FastAPI) and the job runner. One SQLite file holds the data. It uses about 60–80 MB of RAM.

## How it works

```
MMSI CSV ──► Layer-1 job ──► mmsi_gallery (mmsi, imo, ship_name, total_photos, photo_id_1..4)
                                   │  "Feed to layer 2" (newest id, or all 4)
                                   ▼
                             Layer-2 job ──► photos + ships  (view photos_full)
                                                     │
                                Exports: CSV / XLSX / JSONL / JSON / SQLite
```

- Jobs run **one at a time**, oldest first. Each job's items are stored in the database, so a job that was running when the server stopped or crashed **resumes by itself** on the next start.
- **Skip existing**, on by default, skips MMSIs already in `mmsi_gallery`, IMOs already in `imo_gallery` and photo ids already in `photos` or `missing`. Re-running a list only scrapes what is new.
- **Skip ships already scraped**, on by default, avoids requests for ships whose IMO is already in `ships`: an IMO job skips those IMOs, and a layer-2 job fed from layer-1 results skips photo ids whose IMO is already there. Turn it off to refresh ship details.
- **Speed.** Each worker waits *delay* seconds between its own requests, so the rate is about `workers ÷ (delay + response time)` requests per second.
- **Blocks (403/429).** After 5 blocked answers in a row the job pauses for 5, 10, 20, 40, then 60 minutes. It then resumes with the delay ×1.5 and retries the blocked items first. It gives up after 6 pauses in a row with no success. All of these numbers can be changed per job.
- With **Use proxies** on, every request (retries included) goes through the next enabled proxy. A job will not start with proxies on and none enabled, so it never silently goes direct from the server's IP.

## Run locally

```bash
python3 -m venv venv
venv/bin/pip install -r requirements.txt
cp .env.example .env            # set ADMIN_PASSWORD
venv/bin/uvicorn app.main:app --port 8000
# open http://127.0.0.1:8000
```

## Deploy to the VPS (Ubuntu/Debian)

```bash
# from your machine
rsync -a --exclude venv --exclude data --exclude .env ./ root@SERVER:/root/scrapper/
# on the server
cd /root/scrapper && sudo bash deploy/setup.sh
```

`setup.sh` does the following:

- installs Python
- adds a 1 GB swap file if the server has no swap
- creates the `scrapper` system user
- copies the app to `/opt/scrapper` and creates the venv
- writes `/opt/scrapper/.env` with a random admin password, which it prints
- starts the `scrapper` systemd service on port 8000

To update, run the same two commands again.

```bash
systemctl status scrapper          # running?
journalctl -u scrapper -f          # server log
systemctl restart scrapper         # after editing /opt/scrapper/.env
```

Job logs are in `/opt/scrapper/data/logs/job_<id>.log` and on each job's page.

**HTTPS / domain (recommended).** On plain `http://IP:8000` the login password crosses the network unencrypted. Either put nginx with Let's Encrypt in front (see `deploy/nginx.conf.example`, then set `HOST=127.0.0.1` and `COOKIE_SECURE=1` in `.env`), or keep `HOST=127.0.0.1` and open the panel through an SSH tunnel: `ssh -L 8000:127.0.0.1:8000 root@SERVER`.

### Bring over existing data

The tables match marine-scrapper's `out/ships.db`, so you can start from it:

```bash
# on your machine: a consistent copy, even while a scraper is writing
sqlite3 out/ships.db ".backup ships_copy.db"
scp ships_copy.db root@SERVER:/opt/scrapper/data/ships.db
# on the server
chown scrapper:scrapper /opt/scrapper/data/ships.db && systemctl restart scrapper
```

Do this before you create jobs on the server, because it replaces the server's database. To load your proxies, paste the lines of `proxies.txt` into the Proxies page.

## Settings (.env)

| Variable | Default | |
|---|---|---|
| `ADMIN_USER` / `ADMIN_PASSWORD` | `admin` / — | panel login (password required) |
| `HOST` / `PORT` | `0.0.0.0` / `8000` | where the service listens (systemd) |
| `COOKIE_SECURE` | `0` | `1` when served over HTTPS |
| `DEFAULT_WORKERS` / `DEFAULT_DELAY` | `4` / `2` | defaults in the new-job forms |
| `DATA_DIR` | `./data` | database, logs, temp files |
| `SECRET_KEY` | generated in `data/.secret_key` | session cookie signing |

## Input formats

- **MMSI file:** a CSV with an `mmsi` column (any other columns are ignored; `,` `;` or tab separated), or a text file with one MMSI per line. Values that are not 9 digits are skipped and counted. You can also paste MMSIs into the form.
- **IMO file:** same, with an `imo` column (`imo_no`, `imo_number` and `IMO Number` headers also work). Values may be written `9811000` or `IMO 9811000`; anything that is not 7 digits with a valid IMO check digit is skipped and counted.
- **Photo id file (layer 2):** a CSV with a `photo_id` column, or one id or `https://www.shipspotting.com/photos/<id>` URL per line.
- **Proxies:** `http://user:pass@host:port`, `socks5h://…`, `host:port:user:pass` (Webshare's list format) or `host:port`. Lines without a scheme get the scheme you pick in the form.

## Layout

```
app/
  main.py      routes: login, dashboard, jobs, proxies, data, exports, /api/status
  runner.py    background job runner (workers, backoff, resume, live status)
  scraper.py   ShipSpotting fetch + parse + save (from marine-scrapper)
  jobs.py      reading uploads, creating jobs, feeding layer 1 → layer 2
  proxies.py   proxy list parsing and testing
  exports.py   CSV / JSONL / JSON streaming, Excel, SQLite copy
  db.py        schema
  templates/   pages      static/   css + live-status js
deploy/        setup.sh, scrapper.service, nginx.conf.example
```
# marine_scrapper
