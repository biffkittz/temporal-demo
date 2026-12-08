# Monitoring, logging and observability

*The demo exposes the raw signals but doesn't ship dashboards. This is the production approach.*

## Three layers of signals

**1. Temporal SDK metrics (from every worker).** Each worker process creates a `TemporalRuntime` with a Prometheus endpoint (`METRICS_BIND_ADDRESS`, default `0.0.0.0:9464`; in the demo, the orchestrator is at `http://localhost:19460/metrics` and payments at `19470+`). These are the metrics that matter most, because they describe *your* side of the system:

| Metric | What it tells you | Typical alert |
|---|---|---|
| `temporal_workflow_task_schedule_to_start_latency` | Workflow workers can't keep up (CPU, slots, cache) | p95 > 1s for 5 min → scale the orchestrator |
| `temporal_activity_schedule_to_start_latency` (by `task_queue`) | Activity backlog per workload | per-queue SLO. Payments: age > 15 min. IOP: suppress during known windows. |
| `temporal_worker_task_slots_available` | Saturated worker | 0 for 5 min |
| `temporal_sticky_cache_hit` / `_miss`, `temporal_sticky_cache_size` | Cache too small → full replays → CPU | hit ratio < 90% |
| `temporal_workflow_task_execution_failed` | Bugs or **non-determinism after a deploy** | any → page, consider rollback |
| `temporal_activity_execution_failed` (by `activity_type`) | Downstream health, as seen by us | rate change; split by error type in logs |
| `temporal_activity_execution_latency` | Downstream latency per call | p99 vs. StartToClose (are we close to timing out?) |
| `temporal_workflow_completed` / `_failed` / `_continue_as_new` | Throughput, unexpected failures | failed > 0 (our workflows return outcomes, so failure means a bug) |
| `temporal_request_failure`, `temporal_long_request_failure` | Worker ↔ Temporal connectivity | sustained > 0 |

**2. Temporal Service metrics (self-hosted).** Frontend `service_errors_resource_exhausted` (RPS limits), request latency; History `persistence_latency`/`persistence_errors`, shard ownership changes, task-processing lag; Matching backlog (`approximate_backlog_count` / age, also via `DescribeTaskQueue`); persistence DB health. Start from the community Grafana dashboards. Temporal Cloud exposes the equivalent through its OpenMetrics endpoint.

**3. Business signals (from Postgres and visibility).** These answer "is the County collecting correctly?":

- **Reconciliation:** rows in `toll.invariant_violations` (must be 0 → page); approved gateway charges not credited after N minutes; files received vs. archived or quarantined; any `BatchFileWorkflow` with `TollStatus='Missing'` (a file vanished before processing → page, runbook entry 12).
- **Flow:** count of running `TollTransactionWorkflow` by `TollStatus` (`CountWorkflows` with visibility queries, as the ops console does); age of the oldest `AwaitingIopDisposition` / `AwaitingPlateReview`; any `BatchFileWorkflow` still `TollStatus='Staging'` 30 min after it started → alert (staging retries without limit, so a cause that persists never fails the workflow; runbook entry 13).
- **Quality:** write-off rate by reason, decline-to-invoice rate, `post_attempts > 1` rate (retries absorbed), quarantined files per day.

## Logging

- Use `Workflow.Logger` in workflows. It is **replay-safe**: no duplicate log lines when history is replayed. Use the injected `ILogger` or `ActivityExecutionContext.Current.Logger` in activities. The SDK attaches workflow ID, run ID, activity type and attempt as logging scopes.
- In production, emit **JSON logs** (`AddJsonConsole` with scopes on) to the central log store, and include business keys (transaction ID, batch ID) in messages. Never log PII (plates, tag numbers, names, addresses): log storage is outside the payload codec. `TollTransactionWorkflow` logs only the transaction ID, status and timeline position; the note text is read through `GetView`. The demo uses single-line console logs for readability.
- Alert on error logs that mean "we got something we can't interpret": `UnexpectedIopStatus` (the IOP Hub sent a disposition status we don't recognize; runbook entry 14). Failure metrics have no error-type label, so the logs are where this shows up.
- Log *decisions* and *anomalies*, not every call: "duplicate payment prevented", "duplicate ledger post suppressed", file quarantined with reason. Temporal history already records every call with inputs and outputs.

## Tracing

Add `Temporalio.Extensions.OpenTelemetry`'s `TracingInterceptor` to the client and workers. Spans then connect *start workflow → workflow tasks → activities → outbound HTTP*, propagated through Temporal headers, so a single toll transaction can be followed across services in Jaeger, Tempo or another backend. Pair it with `Temporalio.Extensions.DiagnosticSource` if the County standardizes on .NET `Meter` and OTLP export instead of the Prometheus endpoint.

## Using Temporal itself as an observability tool

- **Search attributes** make the pipeline queryable. "What is stuck, and where?": `ExecutionStatus='Running' AND TollStatus='Charging'`. "Everything from batch X": `BatchId='X'`.
- **Queries** (`GetView`) give live state plus a timeline without touching history.
- **Activity Summaries** make the event history readable by non-engineers, such as auditors and finance.
- **Pending activity details** (attempt, last failure, next attempt time) are the first stop in any incident. See the [runbook](runbook.md).
