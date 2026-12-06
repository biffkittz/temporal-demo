#!/usr/bin/env bash
# ════════════════════════════════════════════════════════════════════════════════════════════════════════════
# scenario.sh - guided, narrated failure scenarios for the live demo. Each one:
#   1. sets up the condition (faults / files / killed containers),
#   2. tells you exactly what to look at in the ops console and the Temporal UI,
#   3. waits for you (Enter), then restores the system and shows the reconciliation.
#
#   scripts/scenario.sh                 list scenarios
#   scripts/scenario.sh <name>          run one        (NONINTERACTIVE=1 to skip the pauses)
#
# Scenarios
#   happy-path        files → schedule → batch → per-transaction workflows → ledger
#   iop-maintenance   IOP Hub down for its "8-hour" window (compressed): work parks, nothing fails, drains after
#   duplicate-payment gateway charges then hangs; activity times out and retries; idempotency key = no double charge
#   rate-limit        gateway limit drops to 5/s during a surge: 429 + Retry-After, server-side task-queue throttle
#   bad-files         corrupt, truncated, schema-invalid, wrong trailer, renamed duplicate, re-drop, batchId conflict
#   lost-credits      ledger DB down mid-run + crash-after-commit: credits are retried, never lost or doubled
#   worker-crash      kill payment + orchestration workers mid-surge, restart Temporal itself; everything resumes
#   plate-review      human-in-the-loop: Update with validator, timer-based SLA expiry
#   versioning        replay tests prove the v2 change is safe for in-flight v1 workflows, then a rolling deploy
# ════════════════════════════════════════════════════════════════════════════════════════════════════════════
source "$(dirname "$0")/lib.sh"
require_stack

S="$(dirname "$0")"
ui_query() { echo "$TEMPORAL_UI/namespaces/default/workflows?query=$(python3 -c 'import sys,urllib.parse;print(urllib.parse.quote(sys.argv[1]))' "$1")"; }
watch() { echo -e "  \033[2mlook at:\033[0m $*"; }

happy_path() {
  banner "Happy path"
  "$S/chaos.sh" reset
  "$S/drop-files.sh" 2 100
  watch "Ops console $CONSOLE - pipeline bars, batches table"
  watch "Schedule 'ftp-poller' → FtpPollerWorkflow → BatchFileWorkflow (child, Abandon) → TollTransactionWorkflow children"
  watch "$(ui_query "WorkflowType='BatchFileWorkflow'")"
  watch "Open any txn-… workflow: Summary column, activity Summaries, TollStatus search attribute, Query 'GetView'"
  pause
  "$S/reconcile.sh" batches
}

iop_maintenance() {
  banner "IOP Hub maintenance window (8 hours, compressed to 90 seconds)"
  "$S/chaos.sh" reset
  "$S/chaos.sh" iop outage 90
  "$S/drop-files.sh" --mix 0.4 0.5 150
  watch "Console: 'IopSubmitting' grows while 'Paid'/'Invoiced' keep flowing - local traffic is unaffected (separate task queue)"
  watch "$(ui_query "TxnKind='InteropTransponder' AND ExecutionStatus='Running'")"
  watch "Open one: pending activity Iop.Submit, last failure 'ServiceInMaintenance', next retry ≤ 20s away (Retry-After → NextRetryDelay, capped at IopMaxRetryInterval)"
  watch "No workflow failed; no thread/worker slot is held while waiting - retries are timers on the server"
  pause
  info "Ending the window early (or just wait for it to expire)…"
  "$S/chaos.sh" iop outage 0
  watch "Within ~20s (the retry cap, not the announced window end): IopSubmitting drains → AwaitingIopDisposition → IopAccepted (or v2: rejected reads billed to the plate owner)"
  pause
}

duplicate_payment() {
  banner "Ambiguous payment failure: the gateway charges the card, then the response is lost"
  "$S/chaos.sh" reset
  "$S/chaos.sh" gateway hang 40 25
  "$S/drop-files.sh" --mix 0.9 0.0 60
  watch "worker-payments logs:  docker compose logs -f worker-payments   ('duplicate payment prevented')"
  watch "Temporal UI: Payments.Charge attempt 1 gives up at ~9s (TimeoutException, just inside its 10s StartToClose; slot freed) → attempt 2 returns the ORIGINAL charge"
  watch "Console reconciliation: 'gateway retries absorbed' > 0, 'No duplicate PAYMENT ledger entries' ✔"
  pause
  "$S/chaos.sh" reset
  "$S/reconcile.sh" | tail -12
}

rate_limit() {
  banner "Payment gateway rate limit during a holiday surge"
  "$S/chaos.sh" reset
  "$S/chaos.sh" gateway ratelimit 5
  "$S/drop-files.sh" 6 200
  watch "Console fault table: gateway 429 counter climbing; pipeline 'Charging' backlog builds and drains steadily"
  watch "429s carry Retry-After → activity sets NextRetryDelay (+ jitter) - no hot retry loop"
  watch "Real fix in prod: set PAYMENTS_TQ_RATE_LIMIT below the contract (server-enforced across ALL payment workers):"
  echo  "      PAYMENTS_TQ_RATE_LIMIT=4 docker compose up -d worker-payments"
  watch "Then: scripts/demo.sh scale payments 3  → throughput does NOT exceed the task-queue limit"
  pause
  "$S/chaos.sh" reset
}

bad_files() {
  banner "Corrupt and duplicate batch files"
  "$S/chaos.sh" reset
  "$S/drop-files.sh" 1 50
  info "Waiting for the good file to be processed and archived…"; sleep 25
  for m in checksum truncated schema trailer; do "$S/drop-files.sh" --corrupt "$m" >/dev/null; ok "dropped corrupt file ($m)"; done
  for m in renamed same conflict; do "$S/drop-files.sh" --duplicate "$m" >/dev/null; ok "dropped duplicate ($m)"; done
  watch "Console 'File events' + folder counts; Temporal UI: $(ui_query "WorkflowType='BatchFileWorkflow' AND TollStatus IN ('Quarantined','Duplicate')")"
  watch "Corrupt/invalid → NON-retryable error types → quarantine (no pointless retries). Duplicates → no new txn workflows."
  pause
  "$S/reconcile.sh" | sed -n '/File dispositions/,/Gateway/p'
}

lost_credits() {
  banner "Ledger database outage + crash-after-commit"
  "$S/chaos.sh" reset
  "$S/chaos.sh" ledger fail-after-commit 30
  "$S/drop-files.sh" 2 150
  sleep 8
  info "Stopping Postgres (the toll authority's ledger DB)…"
  docker compose stop postgres
  watch "Console: 'PostingLedger' count grows; reconciliation shows Postgres unavailable"
  watch "Temporal UI: Ledger.Post retrying with backoff - the charge result is already durable in workflow history"
  pause
  info "Starting Postgres again…"
  docker compose start postgres
  sleep 10
  watch "'Every approved charge is credited in the ledger' converges to ✔; 'duplicate posts absorbed' > 0 from the injected crashes"
  pause
  "$S/chaos.sh" reset
  "$S/reconcile.sh" | tail -14
}

worker_crash() {
  banner "Worker crashes and a Temporal server restart mid-surge"
  "$S/chaos.sh" reset
  "$S/drop-files.sh" 6 200
  sleep 10
  info "Killing worker-payments and worker-orchestrator (SIGKILL - no graceful shutdown)…"
  docker compose kill worker-payments worker-orchestrator
  watch "Console: counts freeze - tasks wait in their task queues (durable backlog), nothing is lost"
  watch "Temporal UI → a txn workflow → pending activity shows no worker; Task Queues tab shows 0 pollers"
  pause
  docker compose start worker-payments worker-orchestrator
  info "Workers back. Now restarting the Temporal server itself…"
  docker compose restart temporal
  watch "Processing resumes from exactly where it stopped (state lives in history, not in worker memory)"
  pause
  "$S/reconcile.sh" batches
}

plate_review() {
  banner "Human in the loop: plate review"
  "$S/chaos.sh" reset
  "$S/drop-files.sh" --mix 0.1 0.1 40
  info "Waiting for workflows to reach AwaitingPlateReview…"; sleep 20
  "$S/review-plate.sh" list || true
  watch "Console 'Plate review queue': image, OCR guess, confidence, live SLA countdown (3 min in demo, 48h in prod)"
  watch "Try a bad plate → validator rejects it with no history written. Confirm a plate → Update returns the resolution."
  watch "CLI: scripts/review-plate.sh approve <id> TX ABC1234   |   scripts/review-plate.sh invalid <id>"
  watch "Leave some alone: after the SLA timer they are written off with an audited reason"
  pause
}

versioning() {
  banner "Safe evolution: patching + replay tests"
  watch "src/TollProcessing.Core/Workflows/TollTransactionWorkflow.cs - Workflow.Patched(\"iop-rejected-bill-plate-owner\")"
  watch "tests/TollProcessing.Tests/Histories/v1/*.json were recorded from the v1 code in production-like runs"
  info "Running replay tests against the current code…"
  if command -v dotnet >/dev/null; then dotnet test tests/TollProcessing.Tests --filter "FullyQualifiedName~Replay" 2>&1 | tail -3; else warn "dotnet SDK not installed on host - skipping"; fi
  watch "Remove the Patched(...) guard and re-run: TMPRL1100 non-determinism on txn-iop-rejected-with-plate-written-off.json"
  pause
  "$S/demo.sh" deploy
}

case "${1:-}" in
  happy-path) happy_path ;;
  iop-maintenance) iop_maintenance ;;
  duplicate-payment) duplicate_payment ;;
  rate-limit) rate_limit ;;
  bad-files) bad_files ;;
  lost-credits) lost_credits ;;
  worker-crash) worker_crash ;;
  plate-review) plate_review ;;
  versioning) versioning ;;
  *) sed -n '3,22p' "$0" | sed 's/^# \{0,1\}//' ;;
esac
