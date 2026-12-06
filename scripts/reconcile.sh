#!/usr/bin/env bash
# ════════════════════════════════════════════════════════════════════════════════════════════════════════════
# reconcile.sh - the "collections report" the County could not trust before. Proves, with SQL against the
# ledger and the payment gateway's own records, that:
#   * no transaction was charged twice                  (gateway idempotency + ledger UNIQUE constraints)
#   * no approved charge is missing from the ledger      ("lost credits"; in-flight ≠ lost - they are retrying)
#   * every batch is accounted for                       (staged = settled + in-flight workflows)
#
#   scripts/reconcile.sh            full report
#   scripts/reconcile.sh batches    per-batch view only
# ════════════════════════════════════════════════════════════════════════════════════════════════════════════
source "$(dirname "$0")/lib.sh"
require_stack

banner "Per-batch reconciliation (toll.batch_reconciliation)"
psql_toll -c "SELECT batch_id, status, txn_count AS txns, settled, in_flight, paid, invoiced, iop, written_off AS w_off,
                     duplicate_posts_suppressed AS dup_posts_absorbed
              FROM toll.batch_reconciliation ORDER BY staged_at DESC LIMIT 25;"
[[ "${1:-}" == "batches" ]] && exit 0

banner "Outcomes (toll.txn_outcomes)"
psql_toll -c "SELECT outcome, count(*) AS txns, to_char(sum(amount_cents)/100.0, 'FM\$999,999,990.00') AS amount,
                     sum(post_attempts - 1) AS duplicate_posts_absorbed
              FROM toll.txn_outcomes GROUP BY outcome ORDER BY outcome;"

banner "Ledger invariants (every row here is a bug - expect none)"
psql_toll -c "SELECT * FROM toll.invariant_violations;"
psql_toll -c "SELECT 'txns with more than one PAYMENT entry' AS check, count(*) AS violations
              FROM (SELECT txn_id FROM toll.ledger_entries WHERE entry_type='PAYMENT' GROUP BY txn_id HAVING count(*) > 1) d;"

banner "File dispositions (toll.file_events)"
psql_toll -c "SELECT event, file_name, left(reason, 90) AS reason FROM toll.file_events ORDER BY id DESC LIMIT 15;"

banner "Gateway ↔ ledger (payment gateway records vs. our ledger)"
console_get api/reconciliation | python3 -c '
import sys, json
r = json.load(sys.stdin)
if "error" in r: print("  ", r["error"]); sys.exit()
print(f"  gateway approved charges : {r["gatewayApprovedCharges"]}  (${r["gatewayApprovedAmountCents"]/100:,.2f})")
print(f"  ledger PAYMENT entries   : {r["ledgerPayments"]}")
print(f"  gateway retries absorbed : {r["gatewayRetriesAbsorbed"]}   (ambiguous retries that would have been duplicate charges)")
print(f"  ledger dup posts absorbed: {r["ledgerDuplicatePostsSuppressed"]}")
for c in r["checks"]:
    print(("  ✔ " if c["ok"] else "  … ") + c["name"] + " - " + c["detail"])
'
