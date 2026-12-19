#!/usr/bin/env bash
# One-time setup on an Ubuntu/Debian VPS. Copy this project to the server, then from its folder:
#     sudo bash deploy/setup.sh
# Safe to run again after an update: it syncs the code, updates packages and restarts the service.
set -euo pipefail

APP_DIR=/opt/scrapper
SRC="$(cd "$(dirname "$0")/.." && pwd)"

apt-get update -qq
apt-get install -y -qq python3 python3-venv rsync sqlite3 >/dev/null

# The app needs Python 3.9+. Ubuntu 20.04 ships 3.8: install its python3.9 package.
PY=python3
if ! python3 -c 'import sys; sys.exit(sys.version_info < (3, 9))'; then
  apt-get install -y -qq python3.9 python3.9-venv >/dev/null
  PY=python3.9
fi

# 1 GB swap: headroom for big exports on a 1 GB box
if ! swapon --show | grep -q .; then
  echo "Adding 1 GB swap file"
  fallocate -l 1G /swapfile && chmod 600 /swapfile && mkswap /swapfile >/dev/null && swapon /swapfile
  grep -q '^/swapfile' /etc/fstab || echo '/swapfile none swap sw 0 0' >> /etc/fstab
fi

id scrapper >/dev/null 2>&1 || useradd --system --home-dir "$APP_DIR" --shell /usr/sbin/nologin scrapper
mkdir -p "$APP_DIR/data"
if [ "$SRC" != "$APP_DIR" ]; then
  rsync -a --delete --exclude venv --exclude data --exclude .env --exclude __pycache__ "$SRC"/ "$APP_DIR"/
fi

# (re)create the venv if missing or built with a Python older than 3.9
if ! "$APP_DIR/venv/bin/python" -c 'import sys; sys.exit(sys.version_info < (3, 9))' 2>/dev/null; then
  rm -rf "$APP_DIR/venv"
  "$PY" -m venv "$APP_DIR/venv"
fi
"$APP_DIR/venv/bin/pip" install -q --upgrade pip
"$APP_DIR/venv/bin/pip" install -q -r "$APP_DIR/requirements.txt"

if [ ! -f "$APP_DIR/.env" ]; then
  PASS="$(python3 -c 'import secrets; print(secrets.token_urlsafe(18))')"
  sed "s/^ADMIN_PASSWORD=.*/ADMIN_PASSWORD=$PASS/" "$APP_DIR/.env.example" > "$APP_DIR/.env"
  echo
  echo "Created $APP_DIR/.env. Admin login: admin / $PASS   (change it in $APP_DIR/.env)"
  echo
fi
chmod 600 "$APP_DIR/.env"
chown -R scrapper:scrapper "$APP_DIR"

# Open the panel port in iptables when the image rejects everything else (e.g. Oracle Cloud).
PORT="$(grep -E '^PORT=' "$APP_DIR/.env" | cut -d= -f2 || true)"; PORT="${PORT:-8000}"
HOST="$(grep -E '^HOST=' "$APP_DIR/.env" | cut -d= -f2 || true)"; HOST="${HOST:-0.0.0.0}"
if [ "$HOST" != "127.0.0.1" ] && iptables -S INPUT | grep -q -- '-j REJECT' \
   && ! iptables -C INPUT -p tcp -m state --state NEW -m tcp --dport "$PORT" -j ACCEPT 2>/dev/null; then
  echo "Opening port $PORT in iptables"
  iptables -I INPUT "$(iptables -S INPUT | grep -n -- '-j REJECT' | head -1 | cut -d: -f1 | awk '{print $1-1}')" \
    -p tcp -m state --state NEW -m tcp --dport "$PORT" -j ACCEPT
  command -v netfilter-persistent >/dev/null && netfilter-persistent save >/dev/null 2>&1 || true
fi

cp "$APP_DIR/deploy/scrapper.service" /etc/systemd/system/scrapper.service
systemctl daemon-reload
systemctl enable scrapper >/dev/null
systemctl restart scrapper
sleep 3
systemctl --no-pager --lines=5 status scrapper || true
echo "Panel: http://<server-ip>:$PORT   Logs: journalctl -u scrapper -f"
