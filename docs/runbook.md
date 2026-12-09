# Runbook: "things broke in prod"

Every entry follows the same flow: **symptom → confirm → act → verify → don't**. Commands assume the `temporal` CLI against the namespace; in the demo, prefix them with `docker compose exec temporal temporal --address 127.0.0.1:7233`.

**First move in any incident:** pick one affected workflow and look at its **pending activity**: attempt number, last failure message and type, next attempt time.

```bash
temporal workflow describe -w txn-<id>
temporal workflow count -q "ExecutionStatus='Running' AND TollStatus='Charging'"
```

---

### 1. The IOP Hub is down (planned 8-hour window or an unplanned outage)
- **Symptom:** `TollStatus IN ('IopSubmitting','AwaitingIopDisposition')` climbing; `Iop.*` failures of type `ServiceInMaintenance` (503) or HTTP 5xx.
- **Confirm:** a pending `Iop.Submit` shows last failure `ServiceInMaintenance` and `nextAttemptScheduleTime` at most `IopMaxRetryInterval` (10 min) away. `Retry-After` is honored up to that cap. Local and plate traffic is still completing.
- **Act:** usually **nothing**. This is designed-for. For a long unplanned outage without Retry-After, backoff is capped at `IopMaxRetryInterval`. To stop calling the hub entirely, pause the IOP activities or scale `worker-iop` to 0. Work waits in `toll-iop`.
- **Verify:** after recovery (early or on time), parked work notices within `IopMaxRetryInterval` and drains at the `IOP_TQ_RATE_LIMIT` pace (no thundering herd: jitter plus the rate limit). To skip even that wait, the experimental `temporal activity reset --query "TollStatus='IopSubmitting'" …` retries parked `Iop.Submit`s at once. Don't use it on `Iop.GetDisposition`: a reset re-arms that activity's timeouts.
- **Don't:** terminate or reset the waiting workflows, or "re-submit" from a script. They'll submit themselves, idempotently.
- **Disposition deadlines during the window:** if a transaction's deadline expires while the hub is down, it does **not** write off. It notes "final check until it gives one" and decides when the hub answers. Expect a small burst of late write-offs or acceptances right after a window.

### 2. Payment gateway is throttling (429) or slow during a surge
- **Symptom:** `Payments.Charge` failures of type `RateLimited`, or `TimeoutException` "abandoned just before this activity attempt's deadline" (the gateway is slow: each such call is an *ambiguous* charge that the retry resolves through the idempotency key); `Charging` backlog; growing activity schedule-to-start on `toll-payments`.
- **Confirm:** is the gateway's limit lower than our `PAYMENTS_TQ_RATE_LIMIT`? (Check the contract or headers.)
- **Act:** **lower** `PAYMENTS_TQ_RATE_LIMIT` to just under the real limit and roll `worker-payments`. It's server-enforced across all pollers, and all pollers must agree on it. Scaling payment pods does **not** increase throughput beyond the limit; only do it if pods are CPU-bound.
- **Verify:** 429 rate near 0; steady drain; reconciliation clean.
- **Don't:** raise the limit to "catch up". That converts a backlog into a ban.

### 3. Duplicate-payment complaint from a customer
- **Confirm:** `SELECT * FROM toll.ledger_entries WHERE txn_id = '<id>'`; `temporal workflow show -w txn-<id>`. Look for `Payments.Charge` attempts > 1 and the `Replayed` flag. Check the gateway for charges with that idempotency key.
- **Likely findings:** two *different* transaction IDs (two real toll events; check the plaza and time), or one charge replayed (no duplicate).
- **Act (if a genuine duplicate exists):** a refund via a compensating workflow keyed by transaction ID. Then find how a second ID was minted upstream (plaza or file issue).

### 4. A deploy caused non-determinism (`TMPRL1100`)
- **Symptom:** `temporal_workflow_task_execution_failed` spikes right after a deploy; workflows show "workflow task failed" and retry every ~10s. **No data is lost; executions are paused, not failed.**
- **Act:** **roll back the worker image** (fastest; tasks then succeed on retry). Or fix forward with a `Workflow.Patched` guard. Add the offending history to `tests/…/Histories` so CI catches it next time.
- **Don't:** terminate the affected workflows. Reset only if a workflow must re-execute from an earlier point (`temporal workflow reset --type LastWorkflowTask` or `--event-id`).

### 5. Backlog building everywhere (holiday surge)
- **Confirm:** which queue? Workflow-task schedule-to-start (orchestrator) or a specific activity queue? Are worker slots at 0? Is the server returning `RESOURCE_EXHAUSTED` (namespace RPS)?
- **Act:** scale the role whose queue is backing up (KEDA/HPA should already be doing this). If the server is throttling, read the cause first: the `resource_exhausted_cause` tag on the server's `service_errors_resource_exhausted` metric, or the cause in the error itself.
  - `RPS_LIMIT` / `CONCURRENT_LIMIT` with healthy persistence latency: raise the namespace limit (self-hosted dynamic config / Cloud support).
  - `PERSISTENCE_LIMIT`: the namespace used up its share of database QPS. Raise it only if the database has headroom.
  - `SYSTEM_OVERLOADED`: the cluster is the bottleneck, and raising limits makes it worse. Throttle callers (`--queue-rps-limit`), check persistence latency, then scale the server.
  - `BUSY_WORKFLOW`: one execution is taking too many requests (signals or updates in a hot loop). Find it and spread the work.
- **Verify:** schedule-to-start back under SLO; batch `in_flight` decreasing.

### 6. Ledger database outage or failover
- **Symptom:** `Ledger.Post` and `Batch.*` failures (connection refused or timeout); `PostingLedger` count rising; reconciliation shows "approved charges awaiting ledger".
- **Act:** recover the DB. Nothing to do on the Temporal side: every charge result is in history and `Ledger.Post` retries indefinitely (backoff capped at 1 min).
- **Verify:** `scripts/reconcile.sh`: "Every approved charge is credited in the ledger ✔", no invariant violations. `duplicate_posts_absorbed` > 0 is expected.
- **Don't:** replay charges or re-run batches by hand.

### 7. Corrupt or duplicate file flood
- **Symptom:** many `BatchFileWorkflow`s with `TollStatus IN ('Quarantined','Duplicate')`; `toll.file_events` filling up.
- **Act:** contact the producer (plaza). Fix the root cause, then re-send. A corrected file with the same name and right content passes validation and is processed; a true duplicate is rejected by content hash and the durable claim.
- **Batch ID conflict:** a human decides which file is authoritative. Never auto-process.

### 8. A bad business rule shipped (e.g., wrong toll amount) and dispatched thousands of transactions
- **Act:**
  1. Stop the bleeding: pause the `ftp-poller` Schedule (`temporal schedule toggle -s ftp-poller --pause --reason "incident"`) and fix the code (patched).
  2. Find the affected executions with visibility (`BatchId IN (...)`).
  3. Correct them with a **batch operation**: signal or update to a correction handler, or reset to before the faulty step. Compensations (refund or adjust) run as workflows keyed by transaction ID, so they are idempotent too.
- **Don't:** run ad-hoc SQL against the ledger. Corrections must go through the same audited path.

### 9. Plate reviews piling up (reviewers unavailable)
- **Symptom:** `AwaitingPlateReview` count high; SLA timers about to expire (expiry leads to an audited write-off).
- **Act:** staffing first. If policy changes (e.g., extend the SLA), new work gets it via the Schedule's `ProcessingPolicy`. Extending *in-flight* timers needs a new Update handler (patched), because a running timer can't be changed from outside.

### 10. Temporal Service unavailable
- **Symptom:** workers log connection failures; nothing progresses.
- **Act:** recover the cluster (persistence first). Workers reconnect automatically; timers that came due during the outage fire on recovery; no work is lost.
- **Verify:** schedule-to-start latencies spike, then normalize; Schedule catch-up window (1 min) prevents a flood of poll runs.

### 11. Workflows FAILED because of a code bug (e.g., the IOP-deadline handler bug)
- **Symptom:** `temporal_workflow_failed` > 0 for `TollTransactionWorkflow`; `toll.batch_reconciliation.in_flight` never reaches 0. Example: `Failed` executions still showing `TollStatus='AwaitingIopDisposition'`.
- **Act:**
  1. Fix and deploy (patched where in-flight histories could diverge).
  2. Re-run the failed executions from their last decision with one **batch reset**. The new run keeps all completed activity results (no re-charge, no re-submit) and decides again with the fixed code:
     ```bash
     temporal workflow reset --type LastWorkflowTask --reason "deadline handler fix" --yes \
       --query "WorkflowType='TollTransactionWorkflow' AND ExecutionStatus='Failed' AND TollStatus='AwaitingIopDisposition'"
     ```
- **Verify:** the same query returns 0; the reset runs complete (written off, or accepted after the final check); `scripts/reconcile.sh` is green.
- **Don't:** start new workflows for those transactions by hand. Reset preserves the audit trail and the idempotency keys.

### 12. A batch file went missing before it was processed
- **Symptom:** a `BatchFileWorkflow` completed with `TollStatus='Missing'`; a red `MISSING` row in `toll.file_events` (console "File events"); an ingest error log "Batch file missing".
- **Confirm:** the `MISSING` event's reason says whether anything was staged ("batch … (N transactions) is STAGED") or not ("nothing was staged"). Check who removed the file from `incoming/` (operator, retention job, producer re-upload).
  ```bash
  temporal workflow list --query "WorkflowType='BatchFileWorkflow' AND TollStatus='Missing'"
  ```
- **Act:** get the original file back from the producer and re-drop it unchanged. The poller starts a new run (`AllowDuplicate`): if rows were already staged, the Postgres claim resumes them, so nothing is billed twice.
- **Verify:** the re-dropped file ends `ARCHIVED` (or `DUPLICATE` if its batch had already been fully dispatched); `scripts/reconcile.sh` shows the batch fully settled.
- **Not an incident:** `TollStatus='AlreadyHandled'`. A poll listed the file just before the previous run moved it; the extra run found it already archived, quarantined or de-duplicated and stopped.

### 13. A batch file is stuck in Staging
- **Symptom:** a `BatchFileWorkflow` is still `TollStatus='Staging'` 30 minutes after it started (alert). Staging retries without limit, so a cause that persists never shows up as a failed workflow, only as a batch whose transactions never appear.
- **Confirm:** find it, then read its pending `Ingest.StageBatchFile` activity: attempt count, last failure, heartbeat details (rows staged so far; `0` = it hasn't got past the download and parse).
  ```bash
  temporal workflow list --query "WorkflowType='BatchFileWorkflow' AND ExecutionStatus='Running' AND TollStatus='Staging' AND StartTime < '<30 min ago, e.g. 2026-12-08T14:00:00Z>'"
  temporal workflow describe -w batch-<sha256>
  ```
- **Act on the last failure:**
  - `TimeoutException … no more data within …s (N bytes received)`: the link to the file service stalls mid-transfer. Fix the link or the service; the next attempt downloads again from the start (staged rows still resume).
  - The same message with N near the file size on every attempt, after ~10 minutes: the file is too big for one attempt over this link. Raise StartToClose for this activity without a deploy, then reset it so the new value applies. Do not pass `--clear-heartbeat-details`: it would throw away the staged-rows resume point. Then raise `ActivityProfiles.Staging` in code for future files.
    ```bash
    temporal activity update-options --workflow-id batch-<sha256> --activity-id <id from describe> --start-to-close-timeout 30m
    temporal activity reset --workflow-id batch-<sha256> --activity-id <id from describe>
    ```
  - `Heartbeat timeout` with no client message: the ingest worker died or is starved (CPU or memory while parsing a large file). Check ingest worker restarts and OOM kills.
  - HTTP 5xx from the file service, or Postgres errors: that dependency's health (entry 6 for Postgres).
- **Verify:** `TollStatus` moves to `Dispatching`, then `Dispatched`.
- **Don't:** raise the heartbeat timeout to "let a slow download through". The download heartbeats as bytes arrive, so a heartbeat timeout means it stalled or the worker died, and a longer timeout only delays noticing. Don't terminate the workflow and re-drop the file before reading the failure: the new run hits the same cause.

### 14. The IOP Hub sends a disposition status we don't recognize
- **Symptom:** error logs "IOP Hub sent an unrecognized disposition status" with error type `UnexpectedIopStatus`; `Iop.GetDisposition` failures rising; `AwaitingIopDisposition` growing while accepted and rejected outcomes stop. Nothing is billed or written off on these: they wait.
- **Confirm:** the pending `Iop.GetDisposition` shows the status the hub sent (`"InReview"`, `""`, or `(missing)` when the field is absent or renamed). Check whether it's one transaction or all of them (a hub API change).
  ```bash
  temporal workflow list --query "ExecutionStatus='Running' AND TollStatus='AwaitingIopDisposition'"
  temporal workflow describe -w txn-<id>
  ```
- **Act:** find out from the hub operator what the status means. If it's a hub bug, they fix it and polling resumes on its own. If it's a new, legitimate status, map it explicitly in `IopActivities.GetDispositionAsync` (to pending, accepted or rejected) and deploy. The next retry runs the new code, so no workflow needs a reset.
- **Verify:** the errors stop; `IopAccepted` and rejection outcomes resume.
- **Don't:** map unknown statuses to "Rejected" to clear the backlog: on the plate path that invoices the owner for a toll their home agency may pay. Don't terminate or write off the waiting workflows.
