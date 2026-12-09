# Production readiness design

## 1. Deploying and scaling workers

- **One image, five roles.** The image is built once per commit (`docker/Dockerfile`, target `worker`) and tagged with the git SHA. Each role is its own Kubernetes workload, selected by `WORKER_ROLE` and polling its own task queue, so roles scale and fail independently:

  | Role (task queue) | Start with | Autoscale on |
  |---|---|---|
  | orchestrator (`toll-orchestration`) | 3 × 1 CPU / 2 GiB (sticky cache) | workflow-task backlog and CPU |
  | ingest (`toll-ingest`) | 2 × 1 CPU / 4 GiB (whole XML file in memory) | activity backlog (bursty file arrivals) |
  | payments (`toll-payments`) | 2 × 0.5 CPU / 512 MiB | slot use only, max ~4. The queue rate limit, not pod count, caps throughput, so a backlog is expected. |
  | iop (`toll-iop`) | 2 × 0.5 CPU / 512 MiB | slot use only, low max. A backlog during maintenance windows is expected. |
  | core (`toll-core`) | 3 × 1 CPU / 1 GiB | slot use (~75%) plus backlog |

  The Worker Controller (below) attaches the autoscaler and a PodDisruptionBudget to each running build. Spread replicas across ≥3 zones.
- **Downstream limits are server-side config.** Set the limit just under the gateway contract, on the task queue itself (`temporal task-queue config set --queue-rps-limit 80 --queue-rps-limit-reason "80% of 100 TPS gateway contract"`). Peak demand is ~22 charges/s, so the headroom drains a backlog: a 1-hour outage at peak clears in ~23 min, never above 80/s. It overrides worker values and records who changed it and why (verified on Server 1.32). The demo's per-worker `PAYMENTS_TQ_RATE_LIMIT` (20/s, sized for the mock gateway's 25/s) is only a fallback. Do the same for `toll-iop`.
- **Graceful shutdown.** `terminationGracePeriodSeconds` exceeds each role's `GracefulShutdownTimeout` (10–30s), so in-flight activities finish. Anything cut off retries idempotently. HTTP calls end just before their attempt's deadline, so a hung dependency never holds a slot past StartToClose.
- **Rollouts** use Worker Versioning, run by the Temporal Worker Controller (below). A build takes traffic only after CI's replay gate passes ([docs/versioning.md](docs/versioning.md)).

### Setting up workers with the Temporal Worker Controller

The [Worker Controller](https://docs.temporal.io/production-deployment/worker-deployments/kubernetes-controller) is a Kubernetes operator for Worker Versioning. When a role's image tag changes, it starts the new build alongside the old ones and moves traffic to it in steps. It removes old builds once the workflows pinned to them have finished: a "rainbow" deployment. It has been GA since May 2026, but its resources are still `temporal.io/v1alpha1`, so pin chart versions. It needs Temporal Cloud or Server 1.29.1+, plus cert-manager.

1. **Install** the CRDs chart, then the controller chart. Add a `Connection` resource with the Frontend address and an mTLS secret (or a Cloud API key).
2. **Create one `WorkerDeployment` per role**, five in all. Each resource has a single pod template, so each role is its own Worker Deployment:
   ```yaml
   apiVersion: temporal.io/v1alpha1
   kind: WorkerDeployment
   metadata: { name: toll-payments, namespace: toll-prod }
   spec:
     workerOptions: { connectionRef: { name: toll-temporal }, temporalNamespace: toll-prod }
     deployment:
       replicas: 2                                         # starting size; the HPA takes over
       template:
         spec:
           terminationGracePeriodSeconds: 40               # > GracefulShutdownTimeout (20s)
           containers:
             - name: worker
               image: registry.example/toll-worker:<git-sha>   # a new tag starts a rollout
               env: [{ name: WORKER_ROLE, value: payments }]
     rollout:
       strategy: Progressive
       steps: [{ rampPercentage: 5, pauseDuration: 15m }, { rampPercentage: 25, pauseDuration: 15m }]
       gate: { workflowType: DeploymentGate }
     sunset: { scaledownDelay: 1h, deleteDelay: 24h }
   ```
3. **Worker settings.** The controller injects four variables into each pod:
   - `TEMPORAL_ADDRESS` and `TEMPORAL_NAMESPACE`, which the worker already reads;
   - `TEMPORAL_DEPLOYMENT_NAME` and `TEMPORAL_WORKER_BUILD_ID`. When these are set, each worker passes them to `DeploymentOptions` (`WorkerDeploymentOptions` with `useWorkerVersioning: true`). Under docker compose they're absent, so the demo's workers stay unversioned.

   Each workflow declares its versioning behavior with `[Workflow(VersioningBehavior = …)]`:
   - `FtpPollerWorkflow` and `BatchFileWorkflow` are **Pinned**: they finish in minutes, on the build that started them.
   - `TollTransactionWorkflow` is **AutoUpgrade**, with `Workflow.Patched` for behavior changes. It can wait 14 days, so pinning it would keep every old build running for two weeks.

   Workers still need their own mTLS certificate or API key. Leave `DEMO_FAULTS` unset: it is the demo's fault-injection hook, and without it workers make no chaos calls.
4. **Roll out** by changing the image tag once CI's replay gate passes.
   - **Activity roles first, orchestrator last.** An activity called from a pinned workflow runs on the newest build of *its own* role, not on the workflow's build. So activity inputs and outputs must stay backward compatible, and new workflow code must not call an activity that isn't deployed yet. The controller doesn't order rollouts across resources, so the pipeline waits until each activity role's new build is Current.
   - **Progressive, with a gate.** For example: 5% for 15 min, 25% for 15 min, then 100%. The gate is a small `DeploymentGate` workflow (to be written), registered on every role. It checks the role's dependency from the new build: gateway sandbox, hub health, database or file service. That catches missing secrets and wrong addresses before any traffic moves.
   - **Rollback.** Redeploying a tag that was Current within the last hour sends all traffic back at once. `scaledownDelay: 1h` keeps that build's pods warm for this. For the orchestrator, roll back only for crashes or config errors. Transactions that already took a newly patched branch would hit non-determinism on the old build, so fix workflow-logic bugs forward.
5. **Autoscale each build** with a `WorkerResourceTemplate`. It creates an HPA (and a PDB) for every running build and removes them with it. The table above gives each role's signal. The metrics come from:
   - **Temporal Cloud:** an HPA with the Prometheus Adapter, using Cloud's per-build backlog (`temporal_cloud_v1_approximate_backlog_count`, 1–3 min behind) and the workers' slot metrics on port 9464.
   - **Self-hosted:** KEDA 2.20+, with a `temporal` trigger reading the backlog from our server and a `prometheus` trigger for slot use. The docs give no per-build backlog metric for the HPA route. KEDA and the Prometheus Adapter can't share a cluster.

   Autoscaling was announced as public preview in March 2026, so confirm its status before relying on it.
6. **Outside the controller:** the `bootstrap` Job (search attributes, Schedule) runs before the workers, and queue rate limits stay server-side. Verify in staging: how the ramp and the gate behave on activity-only roles, and that the payments rate limit holds across builds.

## 2. Failure modes designed for

The "Shown by" column names scenarios from `scripts/scenario.sh`, or tests.

| Failure | Design response | Shown by |
|---|---|---|
| Ambiguous payment: charged, response lost; worker killed | Idempotency key = transaction ID; the call gives up just inside StartToClose; the retry gets the original charge | `duplicate-payment`, `worker-crash` |
| Charged but never credited: ledger down, crash after commit | Charge result is in history before `Ledger.Post` runs; the post retries until it lands; PK/UNIQUE + `ON CONFLICT` absorb repeats | `lost-credits` |
| IOP Hub 8-hour window, flakiness | Own queue; `Retry-After` → `NextRetryDelay`, clamped to the activity's `MaximumInterval` (an early end is noticed within 10 min) | `iop-maintenance` |
| No IOP disposition within 14 days | Hub said "pending": audited write-off. Hub unreachable at the deadline: one final check once it answers. | deadline tests |
| Gateway 429s, holiday surge | Server-side queue rate limit; the backlog waits durably | `rate-limit` |
| Corrupt, truncated or invalid file | SHA-256, XSD (root namespace included) and trailer checks → non-retryable → quarantine + audit event | `bad-files`, parser tests |
| Duplicate file or transaction | Content-hash workflow ID + Postgres claim; `txn-{id}` with `RejectDuplicate` + ledger PK | `bad-files`, re-run test |
| Worker crash or redeploy; Temporal restart | Stateless workers; state in history; ingest heartbeats catch a dead worker in 30s | `worker-crash` |
| Plate never reviewed | Durable 48-hour SLA timer → audited write-off | `plate-review`, time-skipping test |
| Non-deterministic change shipped | `Workflow.Patched` + replay gate; a failed workflow task retries, so you can roll back or fix forward | `ReplayTests`, `versioning` |
| Bad build or bad config shipped (crash, missing secret, wrong address) | Worker Controller: gate workflow on the new build, progressive ramp, one-step rollback within 1 hour | staging rollout drill (not in the demo) |
| Very large file | Claim-check staging; pages of ≤500; continue-as-new every 1,000 children (the limit is 2,000) | `BatchFileWorkflowTests` |

## 3. Validating replay safety and production readiness

1. **Determinism by construction.** No I/O in workflow code; only `Workflow.*` time, randomness and timers. Config arrives as input. Code review uses the [checklist](docs/enablement-temporal-footguns.md), and the .NET SDK's tracing listener catches some improper calls at runtime.
2. **Replay gate in CI.** `ReplayTests` replays recorded histories against every candidate build.
   - **Sampling:** a nightly export (`scripts/export-histories.sh`) samples production per workflow type *and* code path (`TxnKind` × outcome), running executions included. Coverage is everything: our first v1 capture missed the changed branch.
   - **PII:** histories contain PII, so keep them encoded and replay them in restricted CI.
3. **Workflow tests** run on the real dev server with stubbed activities (time-skipping for the 48-hour SLA). Each review fix shipped with a test shown to fail without it.
4. **Staging soak and fault drills.** Run a day of production-shaped files at ×3, plus the same chaos scenarios against staging dependencies. Exit criteria: zero reconciliation breaks, SLOs met, no failed workflows or workflow tasks.
5. **Shadow, then pilot.** One plaza runs in shadow against a shadow ledger, reconciled daily with the legacy system. Then Temporal becomes authoritative for that plaza, then roll out plaza by plaza. Finance owns the exit criteria.

## 4. Key tradeoffs

| Choice | Benefit | Cost / mitigation |
|---|---|---|
| One workflow per transaction | Isolation; per-transaction audit trail; independent long waits | More executions and actions; fine at ~500K/day |
| Dispatch and detach | IOP and review waits never block a batch; bounded history | "Batch done" means handed off; settlement comes from the reconciliation view |
| Retry money paths until recovery | Never invoice someone who may have been charged | Needs alerts on attempts and backlog age, plus a runbook for when a human steps in |
| Retry-as-poll for dispositions | Tiny history, simple code | Up to one poll interval of latency; a webhook → Update would be faster |
| `Retry-After` capped at `MaximumInterval` | Early recovery noticed in ≤10 min; untrusted headers can't park work | ~48 cheap failed calls per parked transaction per window, bounded by the rate limit |
| Claim-check in Postgres | Small histories; SQL reconciliation | Postgres on the ingest path; object storage for huge files |
| Worker Controller, one `WorkerDeployment` per role | Automated rainbow rollouts with ramp, gate and rollback; autoscaling per build | Activities follow their own role's newest build (compatible contracts, activity roles deploy first); one more operator plus cert-manager to run |

## 5. Metrics and alerts

Thresholds are in [docs/observability.md](docs/observability.md).

**Application** (SDK metrics plus business SQL)
- **Page:**
  - `temporal_workflow_task_execution_failed` > 0. A non-determinism `failure_reason` means roll back.
  - `temporal_workflow_failed` > 0. No business path ends in a failed workflow, so any failure is a bug (runbook entry 11).
  - Workflow-task schedule-to-start p95 > 1 s for 5 min.
- **Activity backlog:** `temporal_activity_schedule_to_start_latency` per queue. Payments queues by design, so alert on backlog *age* > 15 min. Suppress IOP alerts during announced windows.
- **Activity failures:** `temporal_activity_execution_failed` by `activity_type`. It has no error-type label, so use logs for that. Alert on any `UnexpectedIopStatus` (the IOP Hub sent a disposition status we don't recognize; runbook entry 14). Pending polls are *Benign*, so they stay out of failure metrics.
- **Capacity:** `temporal_worker_task_slots_available` = 0, sustained; sticky-cache hit rate < 90%.
- **Rollouts:** a role whose new build doesn't become Current, or an orchestrator build still Draining hours later (a stuck pinned batch).
- **Business:** page on any `toll.invariant_violations` row, an approved charge not credited within 1 hour, or a `BatchFileWorkflow` ending with `TollStatus='Missing'` (a file vanished unprocessed; runbook entry 12). Alert on a batch still `Staging` 30 minutes after it started: staging retries without limit, so a cause that persists (a stalling link, a file too big for one attempt) never fails the workflow (runbook entry 13). Track the review queue, the oldest IOP wait, write-offs by reason, and the rate of `post_attempts > 1`.

**Temporal Service**
- **Frontend:** `service_errors_resource_exhausted`, `service_latency` p99.
- **History:** `persistence_latency` p99, `persistence_errors`.
- **Matching:** `approximate_backlog_count`, `approximate_backlog_age_seconds` per queue.
- **Persistence DB:** CPU, IOPS, connections vs. `maxConns`, replication lag.
- **Schedules:** `schedule_missed_catchup_window`, `schedule_action_errors` on `ftp-poller`.
