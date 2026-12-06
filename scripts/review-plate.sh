#!/usr/bin/env bash
# ════════════════════════════════════════════════════════════════════════════════════════════════════════════
# review-plate.sh - the human-in-the-loop step from the command line (the ops console does the same in a UI).
#
# Low-confidence plate reads park the TollTransactionWorkflow on
#     Workflow.WaitConditionAsync(() => review != null, PlateReviewTimeout)
# This script finds them with a Visibility query, inspects them with a Query, and resolves them with the
# validated `SubmitPlateReview` Workflow Update - all via the standard `temporal` CLI.
#
#   scripts/review-plate.sh list                              workflows waiting for review (Visibility query)
#   scripts/review-plate.sh show ID                           live state + timeline (Query: GetView)
#   scripts/review-plate.sh approve ID STATE PLATE [REVIEWER] confirm/correct the plate (Update)
#   scripts/review-plate.sh unreadable ID [REVIEWER]          mark the image unusable → audited write-off
#   scripts/review-plate.sh invalid ID                        send a bad plate to watch the VALIDATOR reject it
#
# ID may be the workflow id (txn-...) or the bare transaction id.
# ════════════════════════════════════════════════════════════════════════════════════════════════════════════
source "$(dirname "$0")/lib.sh"
require_stack

wfid() { [[ "$1" == txn-* ]] && echo "$1" || echo "txn-$1"; }

update() {
  local id; id=$(wfid "$1")
  info "temporal workflow update execute --workflow-id $id --name SubmitPlateReview --input '$2'"
  tcli workflow update execute --workflow-id "$id" --name SubmitPlateReview --input "$2"
}

case "${1:-list}" in
  list)
    tcli workflow list --query "WorkflowType='TollTransactionWorkflow' AND ExecutionStatus='Running' AND TollStatus='AwaitingPlateReview'" --limit 50
    ;;
  show)
    tcli workflow query --workflow-id "$(wfid "${2:?id}")" --name GetView --output json | python3 -c '
import sys, json
v = json.load(sys.stdin)["queryResult"][0]; t = v["Transaction"]
print(f"{t["TransactionId"]}  status={v["Status"]}  kind={v["Kind"]}  amount=${t["AmountCents"]/100:.2f}")
if t.get("PlateNumber"):
    print(f"OCR plate {t["PlateState"]}-{t["PlateNumber"]} @ {t["PlateConfidence"]*100:.0f}%   image ref {t["ImageRef"]}")
if v.get("ReviewDeadlineUtc"): print(f"review deadline (UTC): {v["ReviewDeadlineUtc"]}")
print("timeline:")
for e in v["Timeline"]: print(f"  {e["AtUtc"][11:19]}  {e["Status"]:<22} {e["Note"]}")
'
    ;;
  approve)
    update "${2:?id}" "{\"ReviewerId\":\"${5:-$USER}\",\"Readable\":true,\"PlateState\":\"${3:?STATE}\",\"PlateNumber\":\"${4:?PLATE}\"}"
    ;;
  unreadable)
    update "${2:?id}" "{\"ReviewerId\":\"${3:-$USER}\",\"Readable\":false}"
    ;;
  invalid)
    update "${2:?id}" "{\"ReviewerId\":\"${USER}\",\"Readable\":true,\"PlateState\":\"Texas\",\"PlateNumber\":\"no good\"}" || \
      ok "Rejected by the update validator - nothing was written to the workflow history."
    ;;
  *) sed -n '3,17p' "$0" | sed 's/^# \{0,1\}//' ;;
esac
