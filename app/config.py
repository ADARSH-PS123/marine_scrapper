"""Settings, read from environment variables (and an optional .env file in the project folder)."""

import os
import secrets
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _load_dotenv(path: Path) -> None:
    """Minimal .env reader: KEY=VALUE lines, # comments. Real environment variables win."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        value = value.strip().strip('"').strip("'")
        os.environ.setdefault(key.strip(), value)


_load_dotenv(ROOT / ".env")

DATA_DIR = Path(os.environ.get("DATA_DIR", ROOT / "data")).resolve()
DB_PATH = Path(os.environ.get("DB_PATH", DATA_DIR / "ships.db")).resolve()
LOG_DIR = DATA_DIR / "logs"
TMP_DIR = DATA_DIR / "tmp"
IMAGES_DIR = DATA_DIR / "images"       # compressed ship images, served at /images/<imo>.jpg
for d in (DATA_DIR, LOG_DIR, TMP_DIR, IMAGES_DIR):
    d.mkdir(parents=True, exist_ok=True)

ADMIN_USER = os.environ.get("ADMIN_USER", "admin")
ADMIN_PASSWORD = os.environ.get("ADMIN_PASSWORD", "")

# Session signing key: from the environment, else generated once and kept in the data folder.
SECRET_KEY = os.environ.get("SECRET_KEY", "")
if not SECRET_KEY:
    key_file = DATA_DIR / ".secret_key"
    if not key_file.exists():
        key_file.write_text(secrets.token_urlsafe(48))
        key_file.chmod(0o600)
    SECRET_KEY = key_file.read_text().strip()

# Set to 1 when the panel is served over HTTPS (cookie gets the Secure flag).
COOKIE_SECURE = os.environ.get("COOKIE_SECURE", "0") == "1"

# Job defaults (each job can override them in the dashboard).
DEFAULT_WORKERS = int(os.environ.get("DEFAULT_WORKERS", "4"))
DEFAULT_DELAY = float(os.environ.get("DEFAULT_DELAY", "2"))
MAX_WORKERS = 40
