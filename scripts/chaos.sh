#!/usr/bin/env bash
# ════════════════════════════════════════════════════════════════════════════════════════════════════════════
# chaos.sh - inject faults into the simulated external systems (same controls as the ops console).
#
# SERVICE is one of: files accounts dmv gateway invoicing iop ledger
#
#   scripts/chaos.sh status                          current settings + request/fault counters
#   scripts/chaos.sh reset                           back to baseline (gateway limit 25/s, IOP 5% flaky)
#   scripts/chaos.sh SERVICE errors PCT              answer HTTP 500 for PCT% of requests (transient failures)
#   scripts/chaos.sh SERVICE latency MS              add MS milliseconds to every request
#   scripts/chaos.sh SERVICE ratelimit N             answer 429 + Retry-After above N req/s (0 = unlimited)
#   scripts/chaos.sh SERVICE outage SECONDS          maintenance window: 503 + Retry-After for SECONDS (0 = end now)
#   scripts/chaos.sh gateway hang PCT [SECONDS]      charge the card, then hang (default 30s) so the caller times
#                                                    out - the classic duplicate-payment trigger
#   scripts/chaos.sh iop disposition-delay SECONDS   how long home agencies take to accept/reject
#   scripts/chaos.sh ledger fail-after-commit PCT    worker "crashes" right after the ledger DB commit
#
# Infrastructure faults are plain docker commands, e.g.:
#   docker compose stop postgres  /  docker compose start postgres
#   docker compose kill worker-payments  /  docker compose start worker-payments
#   docker compose restart temporal
# ════════════════════════════════════════════════════════════════════════════════════════════════════════════
source "$(dirname "$0")/lib.sh"
require_stack

pct() { python3 -c "print(float('$1')/100)"; }

case "${1:-status}" in
  status)
    mock_get chaos | python3 -c '
import sys, json
d = json.load(sys.stdin)
print(f"{"service":<10}{"err%":>6}{"lat ms":>8}{"rate/s":>8}{"outage":>8}{"hang%":>7}{"fail%":>7}   {"reqs":>7}{"500":>6}{"429":>6}{"503":>6}{"hangs":>6}")
for s, c in d["config"].items():
    k = d["counters"].get(s, {})
    print(f"{s:<10}{c["errorRate"]*100:>6.0f}{c["latencyMs"]:>8}{c["rateLimitPerSecond"]:>8.0f}{("DOWN" if c["inOutage"] else "-"):>8}"
          f"{c["hangAfterCommitRate"]*100:>7.0f}{c["failAfterCommitRate"]*100:>7.0f}   {k.get("requests",0):>7}{k.get("injectedErrors",0):>6}"
          f"{k.get("rateLimited",0):>6}{k.get("outageRejections",0):>6}{k.get("hangs",0):>6}")
'
    ;;
  reset) mock_post chaos/reset >/dev/null; ok "All faults cleared (baseline restored)." ;;
  -h|--help|help) sed -n '3,22p' "$0" | sed 's/^# \{0,1\}//' ;;
  *)
    svc="$1"; what="${2:?what: errors|latency|ratelimit|outage|hang|disposition-delay|fail-after-commit}"; v="${3:?value}"
    case "$what" in
      errors)            patch="{\"errorRate\":$(pct "$v")}" ;;
      latency)           patch="{\"latencyMs\":$v}" ;;
      ratelimit)         patch="{\"rateLimitPerSecond\":$v}" ;;
      outage)            patch="{\"outageSeconds\":$v}" ;;
      hang)              patch="{\"hangAfterCommitRate\":$(pct "$v"),\"hangSeconds\":${4:-30}}" ;;
      disposition-delay) patch="{\"dispositionDelaySeconds\":$v}" ;;
      fail-after-commit) patch="{\"failAfterCommitRate\":$(pct "$v")}" ;;
      *) die "unknown fault '$what'" ;;
    esac
    mock_put "chaos/$svc" "$patch" >/dev/null
    ok "$svc: $what = $v"
    ;;
esac
