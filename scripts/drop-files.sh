#!/usr/bin/env bash
# ════════════════════════════════════════════════════════════════════════════════════════════════════════════
# drop-files.sh - generate toll batch files on the simulated batch-file ("FTP") service.
#
# The polling Schedule picks them up within POLL_INTERVAL_SECONDS (default 10s). Each file = 1 BatchFileWorkflow,
# each transaction = 1 TollTransactionWorkflow.
#
#   scripts/drop-files.sh [FILES] [TXNS_PER_FILE]     good files (default 2 x 100)
#   scripts/drop-files.sh --surge                     holiday surge: 20 files x 300 txns = 6,000 transactions
#   scripts/drop-files.sh --corrupt MODE              one bad file. MODE:
#        checksum   bytes changed after the .sha256 sidecar was written  → quarantined (CorruptBatchFile)
#        truncated  upload died part-way                                 → quarantined (CorruptBatchFile)
#        schema     XML violates the XSD                                 → quarantined (InvalidBatchFile)
#        trailer    trailer record count is wrong                        → quarantined (InvalidBatchFile)
#   scripts/drop-files.sh --duplicate MODE            re-send the most recent good file. MODE:
#        renamed    identical bytes under a new file name                → moved to duplicates/, nothing re-charged
#        same       identical file re-dropped under the same name        → moved to duplicates/
#        conflict   same batchId, DIFFERENT content                      → quarantined (BatchIdConflict)
#   scripts/drop-files.sh --mix LOCAL IOP             change the traffic mix, e.g. --mix 0.2 0.7 (rest = plate-only)
#   scripts/drop-files.sh --list                      show what's in incoming/archive/quarantine/duplicates
# ════════════════════════════════════════════════════════════════════════════════════════════════════════════
source "$(dirname "$0")/lib.sh"
require_stack

case "${1:-}" in
  --surge)     body='{"files":20,"txnsPerFile":300}' ;;
  --corrupt)   body="{\"files\":1,\"txnsPerFile\":25,\"corrupt\":\"${2:?mode: checksum|truncated|schema|trailer}\"}" ;;
  --duplicate) body="{\"duplicate\":\"${2:?mode: renamed|same|conflict}\"}" ;;
  --mix)       body="{\"files\":1,\"txnsPerFile\":${4:-100},\"localPct\":${2:?local},\"interopPct\":${3:?iop}}" ;;
  --list)      mock_get admin/files | pretty; exit 0 ;;
  -h|--help)   sed -n '3,22p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
  *)           body="{\"files\":${1:-2},\"txnsPerFile\":${2:-100}}" ;;
esac

info "POST /admin/drop $body"
mock_post admin/drop "$body" | pretty
ok "Files will be picked up by the 'ftp-poller' Schedule within ~${POLL_INTERVAL_SECONDS:-10}s."
echo "   Watch: $CONSOLE   |   $TEMPORAL_UI/namespaces/default/workflows?query=WorkflowType%3D%22BatchFileWorkflow%22"
