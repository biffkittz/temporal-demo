# Top 5 Temporal footguns, from building this system (and how to avoid them)

*A one-session enablement guide for the County's engineers. These five are the ones that actually cost us something while building the toll workflows. Each item gives the symptom, why it happens, the fix, what happened here, and where the repo now does it right, so you can copy the pattern.*

None of the bugs we shipped was a classic non-determinism bug: we designed for that from day one. All three that a third-party review found were in how **failures, retries and timeouts** behave, and that weighting shows below.

---

### 1. Changing code that running workflows will replay
**Symptom:** `[TMPRL1100] Nondeterminism error` after a deploy, with workflow tasks failing and retrying until you roll back. Only executions that were in flight during the deploy are affected.
**Why:** a worker rebuilds a workflow's state by re-running its code against the recorded history (see the teaching note below). The code must make the same decisions in the same order. That breaks if workflow code:
- does I/O, or reads the clock, `Guid.NewGuid()`, `Random`, config or static state;
- uses `Task.Run`, `Task.Delay` or `ConfigureAwait(false)`;
- iterates an unordered collection;
- or simply changes what it does while executions started on the old code are still running.

**Fix:**
- Workflow code only *decides*; activities *do*. Use `Workflow.UtcNow`, `Workflow.NewGuid()`, `Workflow.Random`, `Workflow.DelayAsync` and `Workflow.WhenAllAsync`. Pass config in as workflow input.
- Guard every behavior change with `Workflow.Patched("id")`: then `DeprecatePatch`, then remove the guard once old executions drain. Or pin executions to a build with Worker Versioning.
- Replay recorded histories in CI, covering every code path, and include running executions. A replay test only proves the paths its histories exercise.
- Deploying a fix doesn't revive a workflow that already **failed**. Re-run it from its last decision with `temporal workflow reset`.

**What happened here:** `TollTransactionWorkflow` can wait 14 days for the IOP Hub, so almost every change meets in-flight executions. We patched twice: `iop-rejected-bill-plate-owner`, and then the fix for footgun #3 (`iop-deadline-final-check`). Our first replay capture for the rejection change came from a transaction *without* a plate, so it never reached the changed branch, and the unpatched code "passed". Workflows already failed by the deadline bug needed a batch reset after the fix.
**In this repo:** `ProcessingPolicy` travels as input. `ReplayTests` replays `Histories/v1` and `v2`. See [docs/versioning.md](docs/versioning.md), and [runbook entry 11](docs/runbook.md) for the batch reset.

### 2. Assuming an activity runs exactly once
**Symptom:** duplicate charges, invoices or ledger rows after a timeout, crash or redeploy.
**Why:** activities are **at-least-once**. A worker can finish the call and die before reporting it, and a timed-out attempt may still have done its work. Temporal runs it again.
**Fix:** make every side effect safe to repeat:
- an idempotency key derived from workflow data, never generated inside the activity, where each attempt would get a new key;
- UNIQUE constraints and `ON CONFLICT` in the database.

**What happened here:** duplicate payments were one of the County's three problems, so this was designed in, and it carried more weight than we expected:
- **Proven by a scenario:** in `duplicate-payment`, the gateway charges the card and then hangs. The retry gets the *original* charge back.
- **Footgun #3's fix relies on it:** that fix deliberately abandons slow calls with their outcome unknown. That's only safe because every retry reuses the same key. The live check prevented 10 duplicate charges this way.

**In this repo:** `Idempotency-Key = transactionId` for the gateway and invoicing; ledger PK/UNIQUE constraints with `ON CONFLICT`; `post_attempts` counts absorbed duplicates; `scripts/reconcile.sh` proves no transaction was charged twice.

### 3. Timeouts that don't behave the way you think
**Symptom:** a workflow *fails* when a deadline expires, instead of taking its "deadline passed" branch. Or retries stall, because a hung call still holds the worker slot its own retry needs.
**Why:** two surprises.
- **The deadline exception isn't a timeout exception.** When `ScheduleToClose` runs out *between* retries (the usual case), the activity fails with `RetryState = Timeout`. Its inner exception is the **last attempt's failure**, not a `TimeoutFailureException`. Code that catches only `TimeoutFailureException` misses it. An `ActivityFailureException` that escapes workflow code then fails the whole workflow for good. (Most other exceptions fail only the workflow *task*, which retries.)
- **The activity is cancelled late.** The server enforces `StartToClose`, but the .NET SDK cancels the activity's token only about **5 seconds later**. Until then, an HTTP or database call with a longer client timeout keeps running and keeps its slot.

**Fix:**
- Catch deadlines on `ActivityFailureException.RetryState == RetryState.Timeout`. Test that path against a real dev server, not a mock that throws what you expect.
- End every outbound call inside the attempt: bound it by the attempt's remaining time minus a margin, and never set `HttpClient.Timeout` above `StartToClose`.
- Set `StartToClose` on every activity, just above one attempt's p99. Use `ScheduleToClose` or timers for business deadlines. Long activities must heartbeat.
- Alert on `temporal_workflow_failed`. When every business outcome is a return value, a failed workflow always means a bug.

**What happened here:** the review found both. The IOP deadline handler caught only `TimeoutFailureException`, so a transaction whose disposition never arrived *failed* instead of being written off. And our HTTP clients' timeouts were 2 to 6 times their activity's `StartToClose`.
**In this repo:** `TollTransactionWorkflow.DispositionAfterDeadlineAsync`; `AttemptDeadline` + `AttemptDeadlineHandler`, registered on every `HttpClient`; `ActivityProfiles.cs`, one timeout and retry profile per downstream system.

### 4. Letting someone else set your retry schedule
**Symptom:** work stays parked long after a dependency recovers; one `Retry-After: 0` fails a payment for good; a bad request is retried thousands of times; retry storms.
**Why:**
- **It replaces the policy.** `NextRetryDelay`, which is how you honor a `Retry-After` header, **replaces** the retry policy for that retry. `MaximumInterval` no longer caps it, and it counts against `ScheduleToClose`.
- **Zero means stop.** Server 1.32 treats a delay of **zero** as "stop retrying", even with unlimited attempts.
- **Layers multiply.** A second retry layer, such as Polly inside the activity, multiplies every attempt.

**Fix:**
- Treat `Retry-After` as untrusted input. Clamp it to [1 s, the activity's `MaximumInterval`], add jitter, and ignore zero and past values.
- Return business outcomes (card declined, account not found) as values. Mark errors no retry can fix as non-retryable.
- Keep one retry layer: Temporal's. Protect a recovering dependency with a server-side task-queue rate limit (`temporal task-queue config set --queue-rps-limit`), not with sleeps in workflow code.
- In retry-as-poll, mark the expected "not yet" failure as `Benign` so it stays out of error logs and failure metrics.

**What happened here:** the review found `Retry-After` passed straight through:
- **Early recovery was missed:** work stayed parked for the whole announced window even when the IOP Hub came back early. After a compressed outage in the demo, work took 131 s to drain; with the clamp, 13 s.
- **Zero failed payments for good:** `Retry-After: 0` would have stopped retries and failed payments permanently.

**In this repo:**
- `ExternalHttp.cs`: 429 and 503 become a clamped `NextRetryDelay`; 400 and 422 are non-retryable.
- The pending-disposition poll is marked `Benign`.
- `toll-payments` and `toll-iop` have queue rate limits.

### 5. PII where the payload codec doesn't reach
**Symptom:** plates, names or addresses in clear text in the Web UI, visibility queries or central logs, even though payloads are encrypted.
**Why:** a payload codec encrypts *payloads*: workflow and activity inputs and results, Signal, Query and Update data, and the summaries shown in the UI. It never touches:
- **workflow IDs or search attributes**, or workflow, activity and task queue names;
- **failure messages**, unless you turn on `EncodeCommonAttributes`;
- **your logs**, which never pass through it.

Activity and workflow **summaries** are encrypted by the codec (they're user-metadata payloads), but anyone the codec server decodes for sees them, and a missing codec shows them in clear text. So we keep them PII-free too, as defense in depth.
**Fix:** keep PII inside payloads. Workflow IDs, search attributes, summaries, failure messages and log lines get opaque IDs and statuses only. Keep the detail in workflow state, behind a Query. Then test it: capture what your workers log and what the history shows, and assert that no PII appears.
**What happened here:** while reviewing the self-hosting plan we found plates in five activity summaries ("Account for plate TX-ABC1234"). We also found plates and owner names in workflow log lines ("Sending invoice to Pat Doe"). Both are fixed, and a test now guards them.
**In this repo:** `Summaries_and_logs_never_show_a_plate_tag_number_or_owner_name`. `Note()` logs only the transaction ID, status and timeline position. `AttemptDeadlineHandler` error messages name only the host and path prefix.

---

### Designed in from day one (still on the checklist)
These were in our earlier top 10. They're classic production footguns, but nothing here broke because we planned for them:
- **Big data in history, unbounded fan-out:** file contents staged in Postgres (claim-check); children started in pages of up to 500; continue-as-new every 1,000 children (the limit is 2,000 pending).
- **One task queue for everything:** five queues, one per workload profile, each sized and rate-limited on its own.
- **Workflow IDs that mean nothing:** `txn-{id}` with `RejectDuplicate` and `batch-{sha256}`, backed by Postgres claims for dedup beyond retention.
- **Flying blind on worker health:** SDK metrics from every worker; alerts on schedule-to-start latency, free slots, sticky-cache hits, and workflow-task and workflow failures. See [docs/observability.md](docs/observability.md).
- **Handlers:**
  - validate Updates in a validator, so invalid requests never reach history;
  - await `Workflow.AllHandlersFinished` before completing;
  - use a `[WorkflowInit]` constructor, so a handler that runs before the main method sees initialized state;
  - register custom search attributes before deploying.

---

## Production readiness checklist (per workflow)

- [ ] Workflow code is deterministic. Inputs and outputs are single, evolvable records.
- [ ] Behavior changes are patched; replay tests cover every code path, including running executions; patch IDs are documented and retired on schedule.
- [ ] Every side effect is idempotent (idempotency key from workflow data, and/or a DB constraint). Retries tested.
- [ ] Every activity has `StartToClose`; long ones heartbeat; business deadlines use `ScheduleToClose` or timers.
- [ ] Deadline paths catch `RetryState.Timeout` and are tested on a dev server. No business outcome ends in a failed workflow.
- [ ] Every outbound call ends inside its attempt: client and DB timeouts are at most `StartToClose`.
- [ ] Business outcomes are returned, not thrown. Non-retryable error types are listed. `Retry-After` is clamped. There is one retry layer. Poll-style "not yet" failures are `Benign`.
- [ ] No PII in workflow IDs, search attributes, summaries, failure messages or logs. Payloads go through a codec.
- [ ] Workflow ID is a business key with a deliberate reuse policy, plus DB-level dedup beyond retention.
- [ ] No unbounded loops or fan-out: continue-as-new and paging are in place; payloads stay KB-sized.
- [ ] Task queue chosen by workload profile; server-side rate limits sit below downstream contracts and above peak demand.
- [ ] Updates have validators; `AllHandlersFinished` is awaited before completion.
- [ ] Workflow tests cover failure paths (time-skipping for timers).
- [ ] Metrics, dashboards and alerts exist (including `temporal_workflow_failed`), and a runbook entry exists for every external dependency outage.
- [ ] Search attributes are registered in every environment; retention and archival meet the audit requirement.

---

## Teaching note: what a deploy does to a transaction that's already running

*A 20-minute whiteboard session for an engineer who has read footgun #1. By the end they should be able to look at a workflow change and say which running executions it affects, and how. It uses a real history from this repo, so every claim can be checked.*

### 1. Read a history (4 min)

Open `tests/TollProcessing.Tests/Histories/v1/txn-iop-rejected-with-plate-written-off.json`. It was recorded under v1: a tag from another agency, the home agency rejected the read, and the toll was written off. Leaving out the workflow-task events and the `SetStatus` search-attribute updates, it reads:

```
 1  WorkflowExecutionStarted   input: the transaction and its ProcessingPolicy
 6  ActivityTaskScheduled      Iop.Submit
 8  ActivityTaskCompleted        → submission ID
13  ActivityTaskScheduled      Iop.GetDisposition   (polls every 15 min, for up to 14 days)
15  ActivityTaskCompleted        → rejected
20  ActivityTaskScheduled      Ledger.Post          (v1: write off)
22  ActivityTaskCompleted
27  WorkflowExecutionCompleted
```

- **Workflow code never calls the IOP Hub.** It issues *commands* ("schedule `Iop.Submit`"), and the server records them as *events*. The events are facts; the code is the only part that ever runs again.
- **Two weeks of polling is three events (13–15).** Retry attempts aren't recorded, only the last attempt and its result. That's why a long wait costs almost nothing in history.

### 2. When replay happens, and what it checks (5 min)

- **Usually it doesn't.** The worker that ran the last workflow task keeps the workflow in memory (the sticky cache) and simply resumes it when event 15 arrives.
- **It happens when that memory is gone:** the worker restarted or was redeployed, the workflow was evicted from the cache, or someone queries a workflow that isn't cached, completed ones included. A transaction that waits 14 days will almost certainly be replayed.
- **Replay runs `RunAsync` from the top.** Each time the code issues a command, the SDK compares it with the next recorded event:
  - **Match:** the recorded result is handed back (`Iop.Submit` "returns" the same submission ID), and the activity is **not** called. Activities never re-run on replay; only retries re-run them.
  - **Mismatch:** `TMPRL1100`. The workflow task fails and keeps retrying, so the execution is stuck, not failed, until the code is fixed or rolled back.
  - **History runs out:** replay is over. From here the code runs live, and its commands become new events.
- **Replay checks what each command is, not what you pass with it.** Change a timeout in `ActivityProfiles` and replay still passes, but a poll that is already scheduled keeps the old value. (The poll interval and deadline are workflow input here, so a config change never reaches running executions at all.)

### 3. The deploy, as an exercise (6 min)

v2 changed what happens after a rejection: bill the vehicle's registered owner from the plate read, instead of writing the toll off.

```csharp
if (Workflow.Patched(Patches.IopRejectedBillPlateOwner) && Txn.PlateNumber is not null)
{
    return await ProcessPlateAsync();   // v2: Accounts.LookupByPlate, then charge or invoice
}
return await WriteOffAsync(...);        // v1: Ledger.Post
```

`Workflow.Patched` follows one rule. Running live, it records a marker event and returns `true`. Replaying, it returns `true` only if that marker is in the history.

v2 is now deployed. Cover the last two columns and ask what each execution does:

| At deploy time, the execution was… | What it does | Why |
|---|---|---|
| **A.** still polling for a disposition (waiting on event 13) | When the rejection arrives, it **bills the plate owner**, even though it started on v1. | Replay ends after event 15. The code reaches `Patched` live, records the marker and takes the new branch. |
| **B.** already rejected, with its write-off `Ledger.Post` retrying because Postgres is down | Finishes the **write-off**. | Replay reaches `Patched` with history still ahead and no marker, so it gets `false`. `WriteOffAsync` schedules `Ledger.Post`, which matches event 20. |
| **C.** completed last week; an auditor queries its timeline (`GetView`) | Answers normally. | A full replay takes the old branch, as in B. |
| **D.** as B, but v2 shipped **without** the patch | **Stuck.** Every workflow-task retry fails: `Activity type of scheduled event 'Ledger.Post' does not match activity type of activity command 'Accounts.LookupByPlate'`. | The new code takes the plate path where history recorded the write-off. |
| **E.** as C, without the patch | The **query fails** with the same error. | Completed executions replay too. |

### 4. What to take away (3 min)

1. **A patch splits executions by whether they had already passed the line, not by when they started.** A is the one people get wrong: a v1 execution with v2 behavior. Here that was the intent (more revenue collected), but check it every time.
2. **A replay test proves only the lines its histories reach.** Without the patch, 10 of the 11 recorded histories still pass. Only this one reaches the changed line. Our first recorded v1 rejection had no plate, so it never reached that line, and the replay tests passed before we added the patch (footgun #1).
3. **Patches are retired in two steps, and late.** Switch to `DeprecatePatch` only when no history *without* the marker can still be replayed. Completed executions count until retention deletes them (row E).

**Try it (2 min).** Run `dotnet test tests/TollProcessing.Tests --filter "FullyQualifiedName~ReplayTests"`: 11 pass. Delete `Workflow.Patched(Patches.IopRejectedBillPlateOwner) && ` from the `if` and run it again. Only `v1/txn-iop-rejected-with-plate-written-off.json` fails, with the error from row D. Put the guard back.

**Discussion.** With Worker Versioning, `TollTransactionWorkflow` could be *Pinned* instead (see [PROD-READINESS-DESIGN.md](PROD-READINESS-DESIGN.md)). What would A do then, and what would it cost?
*Answer:* A stays on v1 and writes off, with no patch needed. But v1 workers must keep running until their last pinned transaction finishes, up to two weeks after every deploy. That's why it's AutoUpgrade plus patching.
