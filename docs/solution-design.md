# Solution design: Toll transaction processing on Temporal

> Audience: customer engineering leads and architects. For how to run the demo, see the [README](../README.md).

## 1. The customer problem, restated

The County Toll Authority's current pipeline has three failure modes. Together they make collections reporting untrustworthy, and that has turned into legal exposure.

| Symptom | Likely root cause in the current system | What has to be true afterwards |
|---|---|---|
| **Duplicate payments** | A payment call times out after the gateway already charged the card. The job is retried or re-run, and the customer is charged again. Batch files are sometimes processed twice. | Each toll transaction is charged at most once, even with crashes, timeouts, redeploys or files dropped twice. |
| **Lost credited payments** | The card is charged, then the process dies (or the DB is down) before the ledger is credited. No durable record links "charged" to "posted". | Every successful charge is eventually credited to the ledger exactly once, and the gap can be measured. |
| **Flaky IOP Hub** | Calls to the regional IOP Hub are synchronous and part of the same job. The hub's random 8-hour monthly maintenance window and general flakiness fail or stall the whole run. | Hub outages delay only interop transactions, never fail them, and nothing else waits on the hub. |
| **Untrustworthy reporting** | There's no per-transaction audit trail of what happened and why. | Every transaction has a complete, queryable record, and the ledger reconciles against the gateway's own records. |

## 2. Architecture at a glance

```mermaid
flowchart LR
    subgraph Ext[External systems]
      FTP[(Batch file service\nXML + .sha256)]
      ACC[Accounts]
      DMV[DMV]
      PGW[Payment gateway\nrate-limited]
      INV[Invoicing]
      IOP[IOP Hub\nflaky + 8h maintenance]
    end

    subgraph T[Temporal service]
      SCH{{Schedule: ftp-poller\nevery N s, overlap=Skip}}
      TQO[[toll-orchestration]]
      TQI[[toll-ingest]]
      TQP[[toll-payments\nserver-side rate limit]]
      TQH[[toll-iop]]
      TQC[[toll-core]]
    end

    subgraph W[Worker deployments: one image, five roles]
      WO[orchestrator\nworkflows only]
      WI[ingest\nlow concurrency, heartbeats]
      WP[payments]
      WH[iop]
      WC[core]
    end

    PG[(Postgres\nledger + staging\nUNIQUE constraints)]

    SCH --> TQO
    TQO <--> WO
    TQI <--> WI --> FTP
    WI --> PG
    TQP <--> WP --> PGW
    TQH <--> WH --> IOP
    TQC <--> WC --> ACC & DMV & INV & PG
```

**Workflows**

| Workflow | Cardinality | Lifetime | Job |
|---|---|---|---|
| `FtpPollerWorkflow` | 1 per Schedule tick | seconds | Lists *ready* files (only those with a `.sha256` sidecar) and starts one `BatchFileWorkflow` per file. The child ID is derived from the content hash, with `ParentClosePolicy.Abandon`. |
| `BatchFileWorkflow` | 1 per file | seconds to minutes | Validates and stages the file. Then it *dispatches and detaches* one `TollTransactionWorkflow` per transaction, in pages, continuing as new every ≤1,000 children. Finally it archives or quarantines the file. |
| `TollTransactionWorkflow` | 1 per toll transaction (ID `txn-{transactionId}`) | seconds; up to days when waiting on IOP or a human | Classifies the transaction, resolves who pays, charges or invoices (or goes through the IOP Hub), then posts to the ledger. Includes the human-in-the-loop plate review. |

```mermaid
flowchart TD
    R[Received] --> K{Kind?}
    K -->|local transponder| AL[Accounts lookup by tag]
    AL -->|no account| P
    AL -->|account| C{card on file\n& autopay?}
    K -->|other agency's tag| S[IOP submit\nRetry-After aware] --> D[Poll disposition\nretry-as-poll]
    D -->|accepted| LR[Ledger: IOP receivable]
    D -->|rejected - v2 patch| P
    K -->|plate only| P{OCR confidence\n≥ threshold?}
    P -->|no| HR[[Wait: SubmitPlateReview Update\nOR review-SLA timer]]
    HR -->|timer fires / unreadable| WO[Ledger: audited write-off]
    HR -->|reviewed plate| PL
    P -->|yes| PL[Accounts lookup by plate]
    PL -->|account| C
    PL -->|none| DM[DMV owner lookup] -->|found| I
    DM -->|not found| WO
    C -->|yes| CH[Charge\nidempotency key = txn id]
    CH -->|approved| LP[Ledger: charge + payment]
    CH -->|declined: business outcome| I[Invoice\nidempotency key = txn id] --> LI[Ledger: charge, invoice ref]
    C -->|no| I
```

## 3. How each customer problem is solved

### 3.1 Duplicate payments: three independent layers

1. **One workflow per transaction, forever.** The workflow ID is `txn-{transactionId}`, with `WorkflowIdReusePolicy.RejectDuplicate`. Re-dispatching a batch (after a retry, a reset, or a duplicate file that slipped through) can't start a second process for the same toll. This is proven in `BatchFileWorkflowTests`: a re-run reports `AlreadyDispatched = 7`.
2. **Idempotency key on the money movement.** The charge (and the invoice) carry the transaction ID as the `Idempotency-Key`. Activities are *at-least-once*: a worker can crash or time out after the gateway charged. The retry is then the *same* charge, and the gateway returns the original. Demo scenario `duplicate-payment` injects exactly that. The gateway commits, then hangs 25s; `StartToClose` is 10s, so the activity retries. Result: N retries absorbed and zero duplicate charges. A `SIGKILL` of the payments worker mid-charge produced the same result in testing.
3. **Batch-file dedup.** Only complete files are picked up (the `.sha256` sidecar is written last). The batch workflow ID is the **content hash**, so two copies of the same bytes can never run concurrently. A durable Postgres claim (`UNIQUE(content_sha256)`, `PK(batch_id)`) then classifies renamed re-sends as **Duplicate**, and "same batch ID, different bytes" as a **Conflict** for a human. This also holds after Temporal's retention window has passed.

### 3.2 Lost credits: the charge result is durable before the ledger write

The charge result is recorded in workflow history the moment the activity completes. The ledger post is a separate activity that retries until it succeeds, with no maximum attempts. If the ledger DB is down for an hour, every paid transaction sits in `PostingLedger` (visible as a search attribute) and completes when the DB returns.

The ledger write itself is exactly-once in effect:

- the outcome row and its double-entry rows are written in **one DB transaction**
- `txn_outcomes.txn_id` is the primary key, and `ledger_entries` has `UNIQUE(txn_id, entry_type)`
- a retry hits `ON CONFLICT` and only increments `post_attempts`, so the demo can show "duplicate posts absorbed"
- the ledger is append-only; nothing ever `UPDATE`s a balance

Demo scenario `lost-credits` stops Postgres mid-run and injects a 30% "crash after commit". The result: approved gateway charges equal ledger PAYMENT entries, both in count and in dollars.

### 3.3 Flaky IOP Hub and the 8-hour maintenance window

- **Isolation:** IOP activities run on their own task queue (`toll-iop`) and worker deployment. A hub outage can only occupy IOP worker slots. Local transponder and plate traffic keeps flowing; in the demo, `Paid` and `Invoiced` keep climbing while `IopSubmitting` piles up.
- **Waiting out the window:** when the hub answers `503 + Retry-After`, the activity throws a retryable `ApplicationFailure` with `NextRetryDelay` taken from `Retry-After`. The retry is a **server-side timer**, so no thread, worker slot or connection is held.
  - **The delay is clamped** to `[1s, the activity's own MaximumInterval]` (for `Iop.Submit`, `IopMaxRetryInterval`: 10 minutes in production). A server-supplied delay bypasses the retry policy entirely, including its `MaximumInterval`, and `Retry-After` is untrusted input.
  - **Cost and benefit of the cap:** a parked transaction makes ~1 cheap attempt per 10 minutes during an 8-hour window instead of one in total. In exchange, a window that **ends early is noticed within 10 minutes**, not at the announced end. A bogus "30 days" can't park a payment, and polling can't be cut short by a delay that overshoots its `ScheduleToClose`. The `toll-iop` rate limit bounds the total load on the hub either way.
  - **Unusable values:** a zero or past `Retry-After` is ignored, and the policy's backoff applies. On Server 1.32, `NextRetryDelay = 0` makes the server *stop retrying* (`RetryState=Timeout`), even with unlimited attempts.
  - **Spreading:** jitter (≤20%, max 5 minutes; below the cap when capped) plus the rate limit prevent a thundering herd at the end of the window.
- **Plain flakiness** (5xx, timeouts) uses normal exponential backoff, capped at `IopMaxRetryInterval`.
- **Disposition polling** is "retry-as-poll". `Iop.GetDisposition` does one cheap check and throws a *benign*, retryable `DispositionPending`. A fixed-interval retry policy is the poll loop, bounded by a `ScheduleToClose` deadline (14 days in production). Retries add no history events, so a two-week wait costs a handful of events. Only `Accepted` and `Rejected` are answers: any other status throws a retryable, *non-benign* `UnexpectedIopStatus`, because the workflow treats "not accepted" as a rejection, which bills the plate owner.
- **When the deadline expires:** the server stops as soon as the *next* retry would land past `ScheduleToClose`. It reports `RetryState = Timeout` wrapping the **last attempt's failure**, not a `TimeoutFailureException`, so the workflow branches on `RetryState`. Then:
  - **The hub's last answer was "pending":** the home agency stayed silent, a business outcome. Write off (audited) for settlement review.
  - **The hub couldn't be asked** (a maintenance 503 or 5xx on the last poll, a hung poll): an outage is not an answer. Make one **final check** that retries until the hub responds, then act on that answer. Without this, a maintenance window in the last ~8 hours would end polling early and write off tolls the agency was about to accept. This is the same rule as payments: technical failures retry until recovery, and only business answers drive business outcomes.
- **No hand-written outage detection or circuit breaker is needed.** Temporal's durable retries are the queue. If ops wants to stop calling the hub during a *known* window, they can pause the IOP activities or scale `worker-iop` to zero. Work simply waits in the task queue.

### 3.4 Audit trail (the legal question)

- **Per transaction:** the full event history. It records every activity input and output, every retry with its failure, timers, the reviewer's Update, and patch markers. The UI shows a human-readable *Summary* on each activity ("Charge $2.75 to ACCT-001228").
- **Live state** is available without reading history through the `GetView` Query, which returns the status plus a timeline of notes.
- **Searchable:** `BatchId`, `TollStatus`, `TxnKind` and `AccountId` search attributes. For example, "every transaction of batch X still in flight" is `BatchId='X' AND ExecutionStatus='Running'`.
- **Long-term (beyond retention):** `toll.txn_outcomes`, `toll.ledger_entries` and `toll.file_events` record who reviewed, which workflow and run, the external references and the reasons. In production, add **Temporal Archival** (history to object storage) for the legal hold.
- **Reconciliation** is built in: the `toll.batch_reconciliation` and `toll.invariant_violations` views, `scripts/reconcile.sh`, and the console's gateway↔ledger checks.

## 4. Fan-out strategy and Temporal limits

**Decision (confirmed with the customer): dispatch and detach.** Each `BatchFileWorkflow` starts one child per transaction and awaits only the child's *start*, with `ParentClosePolicy.Abandon`. The batch is "done" when every transaction is durably owned by its own workflow. Settlement progress is a query (the reconciliation views, or `BatchId=…` visibility), not a parent waiting on 50,000 children.

Why not have the batch wait for its children? An 8-hour IOP outage or a 48-hour plate review would hold slots in any sliding window, and fast local transactions would queue behind slow interop ones. Detaching removes that coupling.

| Limit (defaults) | How the design respects it |
|---|---|
| **2,000 pending child workflows** per parent | ≤ `MaxChildrenPerRun` (1,000) children per run, then `ContinueAsNew` with a checkpoint (cursor, counters). Abandoned children don't count against the next run. |
| **2,000 pending activities** per workflow | The batch never has more than 1 activity pending; a transaction never more than 1. |
| **History: 51,200 events / 50 MB** (warning at 10K / 10 MB) | About 3 events per child, so ≤ about 3K events per batch run. `Workflow.ContinueAsNewSuggested` is honored too. A transaction history is about 27 to 40 events. |
| **2 MB payload / 4 MB gRPC message** | File contents never enter history (claim-check: staged in Postgres, loaded in pages of ≤500). Child inputs are about 1 KB. |
| **Workflow-task completion size** | Children start in pages of `DispatchPageSize` (≤500 commands per workflow task). |

**Downstream protection lives in the task queues, not in the fan-out.** A burst of 50,000 transaction workflows turns into a durable backlog on `toll-payments`. The server dispatches it no faster than `MaxTaskQueueActivitiesPerSecond`. That limit is enforced by the server *across all payment workers*, so scaling out workers can never breach the gateway's contract. If the gateway still answers 429, the `Retry-After` is honored via `NextRetryDelay`.

## 5. Workload profiles, task queues and host targeting

| Task queue / role | Work profile | Key settings (demo) | Scale signal |
|---|---|---|---|
| `toll-orchestration` | Workflow tasks only: deterministic, CPU-light, memory for the sticky cache | `MaxConcurrentWorkflowTasks=100`, `MaxCachedWorkflows=5000` | workflow-task schedule-to-start latency |
| `toll-ingest` | Download plus XML/XSD parse plus bulk insert; memory and I/O heavy, bursty | `MaxConcurrentActivities=2..4`, heartbeat 30s, StartToClose 10m | ingest backlog; memory |
| `toll-payments` | Gateway calls; external rate limit | `MaxTaskQueueActivitiesPerSecond` below the contract (demo 20/s against a 25/s gateway) | backlog *age* vs. SLA (more workers won't raise throughput past the limit) |
| `toll-iop` | Hub calls; long outages | separate deployment; own rate limit | backlog during the window is *expected* |
| `toll-core` | Accounts, DMV, invoicing, ledger, bookkeeping; high-concurrency I/O | `MaxConcurrentActivities=100`, Npgsql pool 40 | schedule-to-start latency; DB pool usage |

All roles ship as one image with `WORKER_ROLE` selecting the queues. That gives one build artifact and one version, while each role is deployed, scaled and resourced independently.

## 6. Retries and timeouts

| Activity | Queue | StartToClose | Retry | Non-retryable | Notes |
|---|---|---|---|---|---|
| `Ingest.ListReadyFiles` | ingest | 30s | 1s→10s, ScheduleToClose 1m | — | A failed poll is retried by the next Schedule tick. |
| `Ingest.StageBatchFile` | ingest | 10m, **heartbeat 30s** | 2s→1m, unlimited | `CorruptBatchFile`, `InvalidBatchFile`, `BatchIdConflict` | Heartbeats while downloading and per 500 rows; resumes from the last heartbeat; inserts are idempotent. |
| `Accounts.*`, `Dmv.LookupOwner` | core | 10s | 1s→1m, unlimited | `InvalidRequest` | 404 is a *result* (null), not an error. |
| `Payments.Charge` | payments | **10s** (shorter than the gateway's worst-case hang; the HTTP call gives up at ~9s) | 2s→2m, unlimited; 429 → `NextRetryDelay` | `InvalidRequest` | A decline is a *result*, so it falls back to an invoice. Technical failures retry until recovery (confirmed business rule). |
| `Invoicing.SendInvoice` | core | 15s | 2s→2m, unlimited | `InvalidRequest` | Idempotency key = transaction ID. |
| `Iop.Submit` | iop | 15s | 2s→`IopMaxRetryInterval`; 503 → `NextRetryDelay(Retry-After)`, capped at `IopMaxRetryInterval` | `InvalidRequest` | The hub dedupes on transaction ID. |
| `Iop.GetDisposition` | iop | 15s | fixed `IopDispositionPollInterval`, **ScheduleToClose = deadline** | `InvalidRequest` | Retry-as-poll. Expiry = `RetryState.Timeout`. Last answer "pending" → audited write-off; hub unreachable or status unrecognized (`UnexpectedIopStatus`) → one final check (retries until the hub answers; "pending" non-retryable). |
| `Ledger.Post` | core | 15s | 1s→1m, unlimited | — | Exactly-once effect via DB constraints. |

**Every IO call ends inside its attempt.** `AttemptDeadlineHandler` (on every HttpClient) abandons a call 1s before the attempt's tightest deadline (StartToClose, ScheduleToClose or heartbeat timeout), including the body read. It throws a retryable `TimeoutException`. The SDK cancels an overrunning activity's token only ~5s *after* the server times it out, and until then the hung call would hold a worker slot its own retry may be waiting for. `HttpClient.Timeout` is only a backstop, set at or below the activities' StartToClose. The one exception is the batch-file download: it streams and heartbeats after every read, and each read gets its own deadline. A file that keeps arriving can use the whole 10-minute StartToClose, and one that stalls fails within the 30s heartbeat timeout. One deadline for the whole body would cap any download at ~29s, because the heartbeat clock starts with the attempt.

There is deliberately **no retry library (Polly) inside activities**. A second retry layer hides failures from Temporal, multiplies attempts, and blows through StartToClose.

## 7. Human in the loop: plate review

A plate read with OCR confidence below the threshold parks the workflow on `Workflow.WaitConditionAsync(() => review != null, PlateReviewTimeout)`. That's a durable timer *and* a condition, and it costs nothing while waiting.

- **`SubmitPlateReview` is a Workflow Update with a validator.** The validator checks that the workflow is awaiting review, that it hasn't already been reviewed, that a reviewer ID is present, and the plate and state formats. A rejected Update writes nothing to history.
- The Update **returns the workflow's decision** to the reviewer, for example "Matched to account ACCT-010936" or "Registered owner found via DMV". The validated decision drives the rest of the workflow, and `ReviewedBy` lands in the ledger. Everything after a review uses the corrected plate, including the ledger reference of a write-off (`UNBILLED:<state>-<plate>`), so an unbilled toll never lands on the misread plate's balance. The camera's own read stays on the staged transaction.
- **SLA expiry** (48h in production, 3 minutes in the demo) leads to an audited write-off with a reason. The workflow never guesses a plate.
- `Workflow.AllHandlersFinished` is awaited before completion, so an in-flight Update is never abandoned.
- Reviewers use the ops console, or `scripts/review-plate.sh` (plain `temporal workflow update execute`). The queue is just a visibility query: `TollStatus='AwaitingPlateReview'`.

## 8. Safe evolution and versioning

See [versioning.md](versioning.md). In short:

- **Workflow patching** is used for the v2 change, "IOP-rejected reads are billed to the plate owner instead of written off". It's guarded by `Workflow.Patched("iop-rejected-bill-plate-owner")`.
- **Replay tests** replay real histories recorded from the v1 code (`tests/…/Histories/v1`). Removing the guard makes CI fail with `TMPRL1100` non-determinism. This was verified.
- **Business knobs travel as workflow input** (`ProcessingPolicy`: Schedule → poller → batch → transaction). They are never read from config inside workflow code. In-flight workflows keep the policy they started with, and a Schedule update changes it for new work only.
- **Explicit activity names** (`[Activity("Payments.Charge")]`) mean renaming a C# method can't break in-flight workflows.
- **Production path:** Worker Versioning (worker deployments with build IDs). Short-lived `FtpPoller` and `BatchFile` workflows are *pinned*. Long-lived `TollTransactionWorkflow`s are *auto-upgrade* with patches. Rainbow deploys drain old versions.

## 9. Capacity model (assumptions to validate with the customer)

| Input | Assumption |
|---|---|
| Transactions per day | 500,000 normal; peak hour about 10% of the day; holiday surge ×3, so **~40 txns/s** at peak |
| Files | 20 plazas × every 15 min ≈ 2,000 files/day, ~250 txns each, plus occasional end-of-day files of 50,000 or more |
| Mix | ~60% local tag, ~20% IOP, ~20% plate only (~30% of those low-confidence) |
| Per transaction | ~5 activities, ~27 to 40 history events, ~8 workflow tasks |

At peak that is roughly 40 workflow starts/s, 200 activities/s and 1,000 to 1,500 history events/s. That is a **modest** load for a properly sized self-hosted cluster (see [self-hosted-temporal.md](self-hosted-temporal.md)), and well within Temporal Cloud.

The payment gateway sees about 0.55 charges per transaction, so ~22 charges/s at peak against an assumed 100 TPS contract. Bursts from file arrivals are absorbed by the `toll-payments` backlog.

*The local demo runs the single-shard SQLite dev server. It processes a few hundred transactions per minute, which is plenty to show behavior. It is not a load test.*

## 10. Questions for the customer, and the assumptions this demo makes

| Question | Why it matters | Assumption in the demo |
|---|---|---|
| How often are files dropped, and how big? | Poll interval; page size; ingest sizing | Every 15 min per plaza; the poll runs every 10s in the demo |
| Can duplicate files be dropped (re-sends, renamed files, re-generated batches)? | Dedup design | **Yes, all three.** Handled by the content hash plus the batch-ID claim. |
| Is the producer's write atomic? Is there a checksum or manifest? | Avoid half-written files | Sidecar `.sha256` written last. If none exists, negotiate one or use a size-stable-for-N-minutes rule. |
| Transactions per day, and peak? | Capacity, shards, worker counts | 500K/day, ×3 holiday surge |
| Payment gateway rate limit and **idempotency-key support**? | Throttle setting; whether the "same charge" guarantee is native | 25/s in the demo; supports `Idempotency-Key`. *If not supported:* look up by merchant reference before charging, and accept a reconciliation step. |
| How does the IOP Hub work: submission API, disposition API or callback, batch files, SLA, maintenance notice? | Poll vs. callback; deadlines | Submit plus disposition poll; dedupes on transaction ID; 503 + Retry-After during maintenance |
| What legally counts as the record of a transaction, and how long must it be kept? | Retention, archival, PII | Ledger tables; Temporal retention ~30 days plus archival |
| Business rule when the gateway is down for a long time? | Retry vs. invoice | **Confirmed:** retry until recovery; invoice only on business declines |
| Plate review staffing and SLA? | Timer value; escalation | 48h, then an audited write-off |
| PII constraints (plates, names, addresses in payloads)? | Encryption | Production: a payload codec (AES-GCM) plus a codec server for the UI. Not in the demo. |

## 11. Deliberately out of scope

HA/DR implementation, multi-region, cost programs, refunds and disputes, invoice payment collection, and real OCR. Each has a clear extension point; for example, refunds would be a compensating workflow keyed by transaction ID.
