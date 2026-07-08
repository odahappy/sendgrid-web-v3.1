#!/usr/bin/env bash
set -euo pipefail
APP_DIR="${APP_DIR:-/opt/sendgrid-web-admin}"
cd "$APP_DIR"

echo "== System =="
lsb_release -a 2>/dev/null || cat /etc/os-release

echo "== Docker =="
docker --version || true
docker compose version || docker-compose version || true

echo "== Compose services =="
if docker compose version >/dev/null 2>&1; then
  docker compose ps
  docker compose logs --tail=80 web || true
  docker compose logs --tail=80 worker || true
else
  docker-compose ps
  docker-compose logs --tail=80 web || true
  docker-compose logs --tail=80 worker || true
fi
