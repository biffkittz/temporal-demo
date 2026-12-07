#!/usr/bin/env bash
# ════════════════════════════════════════════════════════════════════════════════════════════════════════════
# lib.sh - shared helpers sourced by the other demo scripts. Not meant to be run directly.
#
# Requirements on the host: bash, docker (with compose v2), curl, and python3 3.12+ to format output.
# scripts/doctor.sh checks all of them.
# Everything Temporal-related runs the `temporal` CLI *inside* the temporal container, so you don't need the
# CLI installed locally.
# ════════════════════════════════════════════════════════════════════════════════════════════════════════════
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

# Load host ports from .env (same values docker compose uses).
if [[ -f .env ]]; then
  set -a; source .env; set +a
fi
TEMPORAL_UI_PORT="${TEMPORAL_UI_PORT:-18233}"
TEMPORAL_GRPC_PORT="${TEMPORAL_GRPC_PORT:-17233}"
CONSOLE_PORT="${CONSOLE_PORT:-18080}"
MOCK_PORT="${MOCK_PORT:-18081}"
POSTGRES_PORT="${POSTGRES_PORT:-15432}"

MOCK="http://localhost:${MOCK_PORT}"
CONSOLE="http://localhost:${CONSOLE_PORT}"
TEMPORAL_UI="http://localhost:${TEMPORAL_UI_PORT}"

bold()   { printf '\033[1m%s\033[0m\n' "$*"; }
info()   { printf '\033[36m▸ %s\033[0m\n' "$*"; }
ok()     { printf '\033[32m✔ %s\033[0m\n' "$*"; }
warn()   { printf '\033[33m! %s\033[0m\n' "$*"; }
die()    { printf '\033[31m✘ %s\033[0m\n' "$*" >&2; exit 1; }
banner() { printf '\n\033[1;44;97m %s \033[0m\n' "$*"; }

# Pretty-print JSON from stdin if python3 is available.
pretty() { if command -v python3 >/dev/null; then python3 -m json.tool 2>/dev/null || cat; else cat; fi; }

# HTTP helpers against the mock services (fault injection, file drops) and the ops console.
mock_get()  { curl -fsS "$MOCK/$1"; }
mock_put()  { curl -fsS -X PUT  "$MOCK/$1" -H 'Content-Type: application/json' -d "$2"; }
mock_post() { curl -fsS -X POST "$MOCK/$1" -H 'Content-Type: application/json' -d "${2:-{\}}"; }
console_get() { curl -fsS "$CONSOLE/$1"; }

# Temporal CLI inside the dev-server container.
tcli() { docker compose exec -T temporal temporal --address 127.0.0.1:7233 "$@"; }

# psql inside the postgres container.
psql_toll() { docker compose exec -T postgres psql -U toll -d toll -v ON_ERROR_STOP=1 "$@"; }

# Interactive pause used by guided scenarios (skipped when NONINTERACTIVE=1).
pause() {
  if [[ "${NONINTERACTIVE:-0}" != "1" ]]; then
    read -r -p $'\033[2m  … press Enter to continue\033[0m ' _
  fi
}

require_stack() {
  curl -fsS "$MOCK/healthz" >/dev/null 2>&1 || die "Demo stack is not running. Start it with: scripts/demo.sh up"
}
