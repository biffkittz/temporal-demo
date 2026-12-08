# Top 10 Temporal footguns we see in production (and how to avoid them)

*A one-session enablement guide for the County's engineers. Each item names the symptom you'll see, the fix, and where this repo does it right, so you can copy the pattern.*

---

### 1. Non-deterministic workflow code
**Symptom:** `TMPRL1100 Nondeterminism error` after a deploy or a worker restart; workflow tasks failing and retrying forever.
**Cause:** workflow code that does I/O, or reads `DateTime.Now`, `Guid.NewGuid()`, `Random`, environment variables, config files or static mutable state; uses `Task.Run`, `Task.Delay` or `ConfigureAwait(false)`; or iterates an unordered collection.
**Fix:** workflow code only *decides*; activities *do*. Use `Workflow.UtcNow`, `Workflow.NewGuid()`, `Workflow.Random`, `Workflow.DelayAsync`, `Workflow.WhenAllAsync`/`WhenAnyAsync`. Pass config in as workflow **input**.
**In this repo:** `ProcessingPolicy` travels as input; all time comes from `Workflow.UtcNow`.

### 2. Changing workflow code without versioning
**Symptom:** the same `TMPRL1100`, but only for executions that were *in flight* during the deploy.
**Fix:** guard behavior changes with `Workflow.Patched("unique-id")` (then `DeprecatePatch`, then remove), or adopt Worker Versioning. **Replay recorded histories in CI.** Activity *implementation* changes don't need patching, as long as the name and signature stay compatible.
**In this repo:** `Patches.IopRejectedBillPlateOwner`; `ReplayTests` fails if you remove the guard. See [versioning.md](versioning.md).

### 3. Assuming activities run exactly once
**Symptom:** duplicate charges, emails or ledger rows after timeouts or worker crashes.
**Fix:** activities are **at-least-once**. Use idempotency keys derived from workflow data (never random), plus UNIQUE constraints / `ON CONFLICT` in the database.
**In this repo:** `Idempotency-Key = transactionId` for the gateway and invoicing; ledger PK and UNIQUE constraints; `post_attempts` counts absorbed duplicates.

### 4. Missing or wrong timeouts
**Symptom:** activities "stuck" for hours after a worker died; or killed while still making progress.
**Fix:** **always set `StartToCloseTimeout`** slightly above the realistic p99 of *one attempt*. Use `ScheduleToCloseTimeout` for an overall business deadline. Long activities must **heartbeat** and set `HeartbeatTimeout`, so a dead worker is detected in seconds. Avoid workflow execution timeouts for business logic; use timers instead.
**Client timeouts must fit inside the attempt:** the server enforces StartToClose and heartbeat timeouts, but the SDK cancels the activity's token only **~5s later** (`CancelReason=Timeout`, measured on .NET SDK 1.22). Until then a hung HTTP or DB call holds a worker slot, possibly the one its own retry is waiting for. Bound each call by the attempt's remaining time minus a margin, and never set `HttpClient.Timeout` above StartToClose. *In this repo:* `AttemptDeadline` + `AttemptDeadlineHandler`. A review found clients at 2–6× StartToClose.
**The heartbeat clock starts with the attempt:** if an activity's first heartbeat comes after a long call (a download), that call gets one heartbeat timeout, however long StartToClose is, and a slow-but-healthy call times out on every attempt. Heartbeat *during* it, driven by real progress. A timer-driven background heartbeat would keep a stalled call looking alive. Whatever the heartbeat sends becomes the details the next attempt resumes from, so send the saved resume point, not 0 or nothing. *In this repo:* the staging download streams and heartbeats after every read (`AttemptDeadlineHandler.ReadBodyAsync`).
**Catching a deadline:** when `ScheduleToClose` runs out *between* retries (the usual case), the server fails the activity with `RetryState = Timeout`, and the inner exception is the **last attempt's failure**, not a `TimeoutFailureException`. Catch on `ActivityFailureException.RetryState == RetryState.Timeout`. Also, a `NextRetryDelay` (e.g., `Retry-After`) longer than the time left ends retries **immediately**, so decide what "deadline hit during an outage" should mean.
**In this repo:** `ActivityProfiles.cs`, one profile per downstream system. Staging heartbeats during the download and after every chunk, and resumes from heartbeat details. `TollTransactionWorkflow.DispositionAfterDeadlineAsync` handles the IOP deadline (a third-party review caught the `TimeoutFailureException`-only version).

### 5. Retrying the wrong things (and retrying twice)
**Symptom:** a bad request retried 10,000 times; or retry storms from Polly inside an activity *plus* Temporal retries.
**Fix:** model business outcomes as **return values** (card declined, account not found). Mark impossible-to-fix errors as **non-retryable** (`ApplicationFailureException(nonRetryable: true)` or `NonRetryableErrorTypes`). Honor `Retry-After` via `NextRetryDelay`, but **clamp it**. It overrides the retry policy entirely: `MaximumInterval` no longer applies, and it counts against `ScheduleToClose`. Also **never send zero**: Server 1.32 treats `NextRetryDelay = 0` as "stop retrying" (`RetryState=Timeout`), even with unlimited attempts. Keep **one** retry layer: Temporal's.
**In this repo:** `ExternalHttp.cs` maps 429 and 503 to `NextRetryDelay`, clamped to `[1s, the activity's MaximumInterval]` (zero or past values are ignored), and 400/422 to non-retryable. A review caught the unclamped version: an 8-hour `Retry-After` hid an early end of maintenance, and `Retry-After: 0` would have failed payments. `CorruptBatchFile` is non-retryable and leads to quarantine.
**Unrecognized values are not answers:** when an external status drives money, accept only the values you know and fail retryably (not *benign*) on anything else. An `if (status == "Accepted") … else reject` quietly turns a new status, an empty one or a renamed field into a business decision. *In this repo:* `Iop.GetDisposition` throws `UnexpectedIopStatus`; before review finding 1.6, an unknown status billed the plate owner.

### 6. Putting big data in history
**Symptom:** `BlobSizeLimitError`, slow replays, workflows terminated at the history limit.
**Fix:** payloads ≤ 2 MB (keep them KB-sized); histories well under 50K events / 50 MB (warning at 10K). Use the **claim-check** pattern (store data in a DB or object store; pass IDs). Use `ContinueAsNew` for long-running loops; check `Workflow.ContinueAsNewSuggested`.
**In this repo:** XML is staged in Postgres and workflows pass `(batchId, seq)` cursors. The batch continues as new every ≤1,000 children.

### 7. Unbounded fan-out
**Symptom:** a parent hits the **2,000 pending children / activities** limit; a burst of work flattens a downstream API.
**Fix:** fan out in pages; continue-as-new between pages, or use a tree of parents; await only what you must. **Throttle at the task queue** (`MaxTaskQueueActivitiesPerSecond` is server-enforced across all workers) instead of sleeping in workflows.
**In this repo:** `BatchFileWorkflow` (dispatch and detach); `toll-payments` rate limit.

### 8. One task queue for everything
**Symptom:** a slow dependency or heavy job starves unrelated work (noisy neighbor); you can't tune or scale per workload.
**Fix:** separate queues and worker deployments per workload profile. Keep workflow workers apart from heavy activity workers. Size each with its own slots, rate limits and resources.
**In this repo:** five queues and roles: orchestration, ingest, payments, iop, core.

### 9. Workflow IDs that don't mean anything
**Symptom:** duplicate processing of the same business entity; can't find "the workflow for transaction X".
**Fix:** use **business IDs** with an explicit reuse policy (`RejectDuplicate`, `AllowDuplicateFailedOnly`, …). Remember that ID uniqueness only holds **within retention**, so back it with a database constraint for permanent dedup.
**In this repo:** `txn-{transactionId}` (RejectDuplicate), `batch-{sha256}`, plus Postgres claims.

### 10. Flying blind on worker health
**Symptom:** "Temporal is slow". It's actually under-provisioned workers, or a full sticky cache.
**Fix:** scrape SDK metrics. Alert on **schedule-to-start latency** (workflow tasks and per activity queue), slots available, sticky cache hit rate and workflow-task failures. Log with the workflow and activity logger (replay-safe, with IDs attached). Set graceful shutdown.
**In this repo:** Prometheus endpoint per worker; `Workflow.Logger`; per-role `GracefulShutdownTimeout`. See [observability.md](observability.md).

**Honorable mentions:**
- Completing a workflow while a Signal or Update handler is still running: await `Workflow.AllHandlersFinished`.
- Validating Update input in the handler instead of a **validator**: invalid requests then pollute history.
- Unregistered custom search attributes: every workflow task fails, forever. Register them in bootstrap and CI fixtures.
- PII in payloads without a codec.

---

## Production readiness checklist (per workflow)

- [ ] Workflow code is deterministic. Inputs and outputs are single, evolvable records, with no secrets or PII in clear text.
- [ ] Every activity has `StartToClose`; long ones heartbeat; business deadlines use `ScheduleToClose` or timers.
- [ ] Every side effect is idempotent (idempotency key and/or DB constraint). Retries tested.
- [ ] Non-retryable error types listed; business outcomes returned, not thrown.
- [ ] Workflow ID is a business key with a deliberate reuse policy; DB-level dedup for beyond retention.
- [ ] No unbounded loops or fan-out: continue-as-new and paging in place; payloads stay KB-sized.
- [ ] Task queue chosen by workload profile; rate limits match downstream contracts.
- [ ] Signals and Updates have validators; `AllHandlersFinished` awaited before completion.
- [ ] Replay tests with recorded histories run in CI; patch IDs documented and retired on schedule.
- [ ] Workflow tests cover failure paths (time-skipping for timers).
- [ ] Metrics, dashboards and alerts exist; a runbook entry exists for every external dependency outage.
- [ ] Search attributes registered in every environment; retention and archival meet the audit requirement.

---

## Teaching note: explain "replay" to a new engineer in 3 minutes

> Think of a workflow as a **recipe being followed by a cook who might faint at any moment**. Temporal is a notebook where every completed step is written down *before* the cook moves on: "bought eggs, result: 12 eggs". If the cook faints, a new cook picks up the notebook and **re-reads the recipe from the top**. Whenever the recipe says "buy eggs", they check the notebook first. It says that already happened, with 12 eggs, so they don't go shopping again; they just use the 12 eggs. Then they continue from the first step that isn't in the notebook.
>
> That's replay. It explains both rules you must follow:
> 1. **The recipe must say the same thing every time it's read** (determinism). If step 3 said "buy eggs" yesterday but "buy flour" today, the notebook no longer matches, and Temporal stops with a non-determinism error. So no `DateTime.Now` or random numbers in the recipe, and changes to the recipe need a version guard (`Workflow.Patched`).
> 2. **Going shopping (activities) can happen more than once** if the cook faints *after* shopping but *before* writing it down. So shopping must be safe to repeat (idempotent): "buy eggs for order #123" is fine to ask twice. A shop that remembers order #123 won't sell them twice.
>
> In this repo, open any `txn-…` workflow in the Web UI. The event history *is* the notebook.
