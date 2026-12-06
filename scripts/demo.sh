#!/usr/bin/env bash
# ════════════════════════════════════════════════════════════════════════════════════════════════════════════
# demo.sh - start, stop and inspect the whole demo (docker compose).
#
#   scripts/demo.sh up              Build images, start everything, wait until healthy, print URLs
#   scripts/demo.sh status          Containers + live pipeline counts + reconciliation summary
#   scripts/demo.sh urls            Print the URLs again
#   scripts/demo.sh logs [service]  Follow logs (e.g. worker-payments). Ctrl-C to stop following.
#   scripts/demo.sh scale <role> N  Scale a worker role, e.g. `scale payments 3` (rate limit stays global!)
#   scripts/demo.sh deploy          Rebuild + rolling-restart the workers (simulates a code deploy)
#   scripts/demo.sh down            Stop containers, KEEP data (Temporal history, ledger, files)
#   scripts/demo.sh reset           Stop containers and DELETE all data volumes (fresh start)
# ════════════════════════════════════════════════════════════════════════════════════════════════════════════
source "$(dirname "$0")/lib.sh"

WORKERS=(worker-orchestrator worker-ingest worker-payments worker-iop worker-core)

wait_healthy() {
  local svc="$1" tries="${2:-90}"
  for _ in $(seq "$tries"); do
    local state
    state=$(docker compose ps --format '{{.Health}}' "$svc" 2>/dev/null | head -1)
    [[ "$state" == "healthy" ]] && return 0
    sleep 2
  done
  die "$svc did not become healthy (see: docker compose logs $svc)"
}

check_ports() {
  for p in "$TEMPORAL_GRPC_PORT" "$TEMPORAL_UI_PORT" "$POSTGRES_PORT" "$MOCK_PORT" "$CONSOLE_PORT"; do
    if (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then
      if ! docker compose ps --format '{{.Publishers}}' 2>/dev/null | grep -q ":$p->"; then
        warn "Host port $p is already in use by something else. Change it in .env and re-run."
      fi
    fi
  done
}

print_urls() {
  bold "Demo is up:"
  echo "  Ops console (faults, file drops, plate review):  $CONSOLE"
  echo "  Temporal Web UI:                                 $TEMPORAL_UI/namespaces/default/workflows"
  echo "  Temporal gRPC (for a local temporal CLI):        localhost:$TEMPORAL_GRPC_PORT"
  echo "  Postgres (toll/toll, db toll):                   localhost:$POSTGRES_PORT"
  echo "  Mock external services API:                      $MOCK/chaos"
  echo "  Orchestrator worker Prometheus metrics:          http://localhost:19460/metrics"
  echo
  echo "  Next: scripts/drop-files.sh 3 200     then watch the console and the Temporal UI."
  echo "        scripts/scenario.sh             lists the guided failure scenarios."
}

cmd="${1:-help}"
case "$cmd" in
  up)
    command -v docker >/dev/null || die "docker is required"
    docker compose version >/dev/null 2>&1 || die "docker compose v2 is required"
    check_ports
    info "Building images and starting the stack (first build takes a few minutes)…"
    docker compose up -d --build
    info "Waiting for Temporal, Postgres and the mock services to be healthy…"
    wait_healthy temporal; wait_healthy postgres; wait_healthy mock-services
    info "Waiting for bootstrap (search attributes + polling schedule)…"
    for _ in $(seq 60); do
      st=$(docker compose ps -a --format '{{.State}} {{.ExitCode}}' bootstrap | head -1)
      [[ "$st" == "exited 0" ]] && break
      [[ "$st" == exited* ]] && die "bootstrap failed: docker compose logs bootstrap"
      sleep 2
    done
    docker compose logs --no-log-prefix bootstrap | sed 's/^/  bootstrap: /'
    ok "All services started."
    print_urls
    ;;
  status)
    docker compose ps --format 'table {{.Service}}\t{{.State}}\t{{.Status}}'
    echo
    bold "Pipeline (running TollTransactionWorkflows by TollStatus):"
    console_get api/overview | python3 -c '
import sys, json
o = json.load(sys.stdin); p = o.get("pipeline") or {}
if "error" in p: print("  Temporal unavailable:", p["error"]); sys.exit()
for k, v in (p.get("inFlightByStatus") or {}).items(): print(f"  {k:<24}{v:>8}")
print(f"  {"running":<24}{p.get("txnRunning",0):>8}   completed {p.get("txnCompleted",0)}   failed {p.get("txnFailed",0)}   batches running {p.get("batchesRunning",0)}")
' || warn "ops console not reachable"
    echo
    bold "Reconciliation:"
    console_get api/reconciliation | python3 -c '
import sys, json
r = json.load(sys.stdin)
if "error" in r: print("  ", r["error"]); sys.exit()
for c in r["checks"]: print(("  ✔ " if c["ok"] else "  … ") + c["name"] + " - " + c["detail"])
' || true
    ;;
  urls) print_urls ;;
  logs) shift; docker compose logs -f --tail 100 "$@" ;;
  scale)
    role="${2:?role: orchestrator|ingest|payments|iop|core}"; n="${3:?count}"
    docker compose up -d --no-recreate --scale "worker-$role=$n" "worker-$role"
    ok "worker-$role scaled to $n"
    ;;
  deploy)
    info "Rebuilding the worker image…"
    docker compose build worker-orchestrator
    for w in "${WORKERS[@]}"; do
      info "Rolling restart: $w (in-flight activities get the graceful-shutdown window)"
      docker compose up -d --no-deps --force-recreate "$w"
      sleep 3
    done
    ok "Deployed. Running workflows continue on the new code (patched changes keep old histories replayable)."
    ;;
  down) docker compose down; ok "Stopped (data kept). 'scripts/demo.sh up' resumes exactly where it left off." ;;
  reset) docker compose down -v --remove-orphans; ok "Stopped and all data volumes deleted." ;;
  *)
    sed -n '3,14p' "$0" | sed 's/^# \{0,1\}//'
    ;;
esac
