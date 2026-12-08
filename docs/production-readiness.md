# Production readiness design

## 1. Deploying and scaling workers

- **One image, five deployments.** The image is built once per commit (`docker/Dockerfile`, target `worker`). On Kubernetes, each role (`orchestrator`, `ingest`, `payments`, `iop`, `core`) is its own Deployment, selected by `WORKER_ROLE`. Each has its own resource profile:

  | Role | Requests / limits | Replicas (start) | Autoscale on |
  |---|---|---|---|
  | orchestrator | CPU 1, memory 2 GiB (sticky cache) | 3 | workflow-task schedule-to-start p95 > 500 ms |
  | ingest | CPU 1, memory 4 GiB (large XML) | 2 | `toll-ingest` backlog > 0 for 5 min |
  | payments | CPU 0.5, memory 512 MiB | 2 | backlog *age* vs. SLA. More pods don't raise throughput past the task-queue rate limit. |
  | iop | CPU 0.5, memory 512 MiB | 2 | backlog outside maintenance windows only |
  | core | CPU 1, memory 1 GiB | 3 | activity schedule-to-start p95 > 1 s |

  Autoscaling: KEDA's Temporal scaler (task-queue backlog), or HPA on SDK metrics. Spread replicas across ≥3 zones, with a PodDisruptionBudget.
- **Graceful shutdown.** `terminationGracePeriodSeconds` is greater than the worker's `GracefulShutdownTimeout` (10 to 30s, set per role), so in-flight activities finish before SIGKILL. Anything cut off simply retries, since every activity is idempotent.
- **Rate limits are configuration, not code.** `PAYMENTS_TQ_RATE_LIMIT` is set below the gateway contract, and every payment worker must use the same value (last poller wins).
- **Rollouts** use Worker Versioning: the deployment name is `toll-processing` and the build ID is the git SHA. Poller and batch workflows are *Pinned* (short-lived, drain naturally). `TollTransactionWorkflow` is *AutoUpgrade* with `Workflow.Patched` for behavior changes. A rainbow deploy keeps old versions until their pinned workflows drain. See [versioning.md](versioning.md).
- **Isolation by namespace.** Use `toll-prod`, `toll-staging` and so on, each with its own retention, mTLS or API key, and authorization. Workers authenticate with per-namespace credentials.

## 2. Failure modes explicitly designed for

| Failure | Design response | Proven in the demo by |
|---|---|---|
| Ambiguous payment (charged, response lost; worker killed mid-call) | Idempotency key = transaction ID; StartToClose shorter than the gateway hang; the call gives up just inside StartToClose, so the slot is freed for the retry | `scenario.sh duplicate-payment`, `worker-crash` |
| Ledger DB outage; crash after commit | Charge result is durable in history; unlimited ledger retries; PK/UNIQUE plus `ON CONFLICT` | `scenario.sh lost-credits` |
| IOP Hub planned window (8h) or flakiness | Separate queue; `Retry-After` → `NextRetryDelay` + jitter, clamped to the activity's `MaximumInterval` (an early end is noticed within 10 min); retry-as-poll with a deadline | `scenario.sh iop-maintenance` |
| Gateway throttling (429), holiday surge | Server-side task-queue rate limit; `Retry-After` honored; backlog lives in Temporal | `scenario.sh rate-limit` |
| Corrupt, truncated or invalid files | SHA-256 sidecar, XSD (root namespace included) and trailer checks → **non-retryable** error types → quarantine plus an audit event | `scenario.sh bad-files`, parser tests |
| Duplicate, renamed or conflicting files | Content-hash workflow ID plus a durable Postgres claim (outlives retention) | `scenario.sh bad-files` |
| Worker crash, OOM, redeploy; Temporal restart | Stateless workers; heartbeats (ingest) detect a dead worker in 30s; state lives in history | `scenario.sh worker-crash` |
| Human never reviews a plate | Durable SLA timer → audited write-off | `scenario.sh plate-review`; time-skipping test |
| Non-deterministic code change shipped | `Workflow.Patched`; replay tests on recorded histories in CI; workflow-task failures *retry* rather than fail, so you can roll back or fix forward | `ReplayTests`; `scenario.sh versioning` |
| Huge file → history or child limits | Claim-check staging, pages, continue-as-new ≤1,000 children per run | `BatchFileWorkflowTests` |
| Duplicate transaction IDs across files | `txn-{id}` + `RejectDuplicate`; ledger PK | `BatchFileWorkflowTests` re-run |

## 3. Validating replay safety and production readiness

1. **Determinism by construction.** No I/O, clock, `Guid` or random calls in workflow code; only `Workflow.UtcNow`, `Workflow.Random`, `Workflow.DelayAsync` and `Workflow.WhenAllAsync`. Config arrives as workflow input. This is enforced in code review with the checklist in [enablement-temporal-footguns.md](enablement-temporal-footguns.md).
2. **Replay tests as a CI gate** (`ReplayTests.cs`). Every history under `tests/…/Histories` must replay. In production, a nightly job runs `scripts/export-histories.sh` against prod. It samples completed *and* running executions for every workflow type and every code path (`TxnKind`, `TollStatus`). The PR pipeline replays those against the candidate build.
3. **Workflow tests with stubs** against the real dev server, and against the time-skipping server for the 48h timer.
4. **Staging soak and fault drills.** Replay a day of production-shaped files (×3 for the surge) and run the same chaos scenarios as this repo against real staging dependencies. Exit criteria: zero reconciliation breaks, schedule-to-start SLOs met, and no workflow-task failures.
5. **Shadow then parallel run.** Phase 1: Temporal processes one plaza in shadow, posting to a shadow ledger, and is reconciled daily against the legacy system. Phase 2: a parallel run with Temporal authoritative for that plaza. Then expand plaza by plaza. Exit criteria are owned by Finance, using `toll.invariant_violations` plus the gateway↔ledger reconciliation.

## 4. Key tradeoffs

| Choice | Benefit | Cost / mitigation |
|---|---|---|
| One workflow per transaction | Isolation, per-transaction audit trail, independent long waits | More executions and actions (cost on Cloud; persistence load self-hosted). Fine at ~500K/day. |
| Dispatch and detach (batch doesn't await children) | IOP and HITL waits never block a batch; bounded parent history | "Batch done" means *handed off*; settlement is a query (reconciliation view, `BatchId` visibility). |
| Retry money paths until recovery | Never invoice someone who might have been charged; no silent give-up | Needs alerting on attempt count and backlog age. On-call runbook defines when a human intervenes. |
| Retry-as-poll for IOP disposition | Tiny history, simple code | Up to one poll interval of latency. A callback (`Signal`/`Update` from a webhook) would be lower latency if the hub supports it. |
| Claim-check in Postgres | History stays small; easy SQL reconciliation | Postgres is on the ingest path (already a dependency). Object storage is the alternative for very large files. |
| Search-attribute upsert per status change | Live operational and audit queries | Extra events and visibility writes. Trim to key transitions at higher scale. |
| Patching (not branching workflow types) | Seamless for long-lived workflows | Patches must be retired deliberately (deprecate, then remove once drained). |

## 5. Metrics and alerts

Details are in [observability.md](observability.md). The short list:

**Application (SDK metrics from every worker, plus business SQL)**
- `temporal_workflow_task_schedule_to_start_latency` p95 > 1s for 5 min → **page**: orchestrator under-provisioned.
- `temporal_activity_schedule_to_start_latency{task_queue}` beyond the SLO per queue. Payments is expected to queue at the rate limit, so alert on *age* (> 15 min). IOP is expected to queue during announced windows, so suppress during them.
- `temporal_workflow_task_execution_failed` > 0 (especially non-determinism, `TMPRL1100`) → **page**: a deploy broke replay. Roll back.
- `temporal_activity_execution_failed{activity_type, error_type}` rate by type, e.g. `RateLimited`, `ServiceInMaintenance`, `InvalidRequest` (any non-zero → ticket). `UnexpectedIopStatus` (an IOP disposition status we don't recognize) → **alert** (runbook entry 14).
- `temporal_worker_task_slots_available == 0` sustained; sticky cache hit rate < 90%.
- **Business:** reconciliation breaks (`toll.invariant_violations` rows, approved charge not credited after 1h, a batch file ending `Missing`) → **page**. A batch file still `Staging` 30 min after it started → **alert** (staging retries without limit; runbook entry 13). Also: count of `AwaitingPlateReview` (staffing), age of oldest `AwaitingIopDisposition`, write-off rate, `post_attempts > 1` rate.

**Temporal service**
- Frontend `service_errors_resource_exhausted` (namespace RPS limits); request latency p99.
- History: `persistence_latency` p99, `persistence_errors`, shard lock contention, task-processing latency.
- Matching: backlog per task queue (`approximate_backlog_count`, `approximate_backlog_age`).
- Persistence DB: CPU, IOPS, replication lag, connection saturation.
- Schedules: missed or skipped actions on `ftp-poller`.
