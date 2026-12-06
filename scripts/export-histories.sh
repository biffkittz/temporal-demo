#!/usr/bin/env bash
# ════════════════════════════════════════════════════════════════════════════════════════════════════════════
# export-histories.sh - download workflow event histories (JSON) for REPLAY TESTING.
#
# Replay testing is how you prove a code change is safe for workflows that are already running: the new code
# is fed the recorded history and must make exactly the same decisions (commands) in the same order. If it
# doesn't, the test fails with a non-determinism error - in CI, instead of in production.
#
# In a real pipeline you'd export a sample of recent histories from production (per workflow type, per code
# path) on a schedule and replay them against every pull request. tests/TollProcessing.Tests/ReplayTests.cs
# replays every *.json under tests/TollProcessing.Tests/Histories/.
#
# Usage:
#   scripts/export-histories.sh                                   # 10 most recent completed workflows of each type
#   scripts/export-histories.sh "WorkflowType='TollTransactionWorkflow' AND TxnKind='InteropTransponder'" 5
#   scripts/export-histories.sh "<visibility query>" <limit> <output dir>
#   scripts/export-histories.sh --id <workflow-id> <output file>   # a single, named history
# ════════════════════════════════════════════════════════════════════════════════════════════════════════════
set -euo pipefail
cd "$(dirname "$0")/.."

temporal_cli() { docker compose exec -T temporal temporal --address 127.0.0.1:7233 "$@"; }

if [[ "${1:-}" == "--id" ]]; then
  id="$2"; out="$3"
  mkdir -p "$(dirname "$out")"
  temporal_cli workflow show --workflow-id "$id" --output json > "$out"
  echo "Exported $id -> $out"
  exit 0
fi

query="${1:-}"
limit="${2:-10}"
outdir="${3:-tests/TollProcessing.Tests/Histories/captured}"
mkdir -p "$outdir"

queries=()
if [[ -n "$query" ]]; then
  queries+=("$query")
else
  for type in FtpPollerWorkflow BatchFileWorkflow TollTransactionWorkflow; do
    queries+=("WorkflowType='$type' AND ExecutionStatus='Completed'")
  done
fi

for q in "${queries[@]}"; do
  ids=$(temporal_cli workflow list --query "$q" --limit "$limit" --output json \
        | python3 -c 'import sys, json; [print(w["execution"]["workflowId"] + " " + w["execution"]["runId"]) for w in json.load(sys.stdin) or []]')
  while read -r id run; do
    [[ -z "$id" ]] && continue
    file="$outdir/${id//[^A-Za-z0-9_.-]/_}.json"
    temporal_cli workflow show --workflow-id "$id" --run-id "$run" --output json > "$file"
    echo "Exported $id"
  done <<< "$ids"
done
