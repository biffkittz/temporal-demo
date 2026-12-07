# Self-hosted Temporal Service plan (high level)

## How Temporal makes this application durable

- **Event-sourced state.**
  - **Commands:** workflow code issues commands (run an activity, start a timer, start a child). The Temporal Service persists each one as an event in that execution's history *before* acting on it.
  - **Results:** the Service records each result (activity completed or failed, timer fired, Update accepted) *before* the workflow sees it.
  - The history, not any process's memory, is the source of truth.
- **Workers are stateless and replaceable.** A worker that dies mid-transaction loses nothing. Another worker replays the history to rebuild the workflow's state *deterministically*, and continues from the exact line where it stopped. That's why the demo survives `docker compose kill` and a Temporal restart with zero reconciliation breaks.
- **Timers, retries and schedules live in the Service.** These are durable server-side timers that cost no threads and survive deploys:
  - the 48-hour review SLA
  - the 14-day IOP deadline
  - the retries through an 8-hour maintenance window
  - the `ftp-poller` Schedule
- **Task queues are durable buffers.** A surge or a downstream outage becomes a backlog that drains at a controlled rate. It never becomes dropped work.

**Applied to the County's problems:**
- **Payments taken but never credited:** the gateway's answer is in history before `Ledger.Post` is scheduled. The post is retried until it lands, whatever crashes in between.
- **Customers charged twice:** after a restart the workflow *knows* the charge happened, because its result is in history, so it never charges again. A retry of an ambiguous call reuses the idempotency key.
- **Files processed twice:** workflow IDs are unique. `batch-{sha256}` is per file content and `txn-{id}` is per transaction.
- **Flaky IOP Hub:** an outage is a pending retry timer, not a failed job.
- **Collections reporting:** each transaction's history and status is its audit trail.

**What Temporal does *not* do for you:** make side effects exactly-once. Activities are at-least-once, which is why the payment gateway gets idempotency keys and the ledger has UNIQUE constraints. Temporal guarantees the call *eventually happens*; idempotency guarantees it *happens once*.

## Persistence selection

**Recommendation for the County: PostgreSQL.**
- **Default store:** ideally a managed HA service (Aurora/RDS PostgreSQL, Azure Database for PostgreSQL Flexible Server) with Multi-AZ, PITR and automated backups.
- **Visibility:** a *separate* PostgreSQL database, using SQL advanced visibility. It supports the custom search attributes and count queries this app relies on (`TollStatus`, `BatchId`, …). Move visibility to Elasticsearch/OpenSearch only if list and count queries become heavy.
- **Not SQLite:** that's what the demo's dev server uses. It is single-node and only for development.

| Driver | PostgreSQL (or MySQL) | Cassandra |
|---|---|---|
| Throughput | Single writer per cluster. A well-sized instance handles thousands of state transitions/s, above our ~1–1.5K history events/s holiday peak. | Scales horizontally to very high throughput |
| Visibility | SQL advanced visibility in the same engine | Needs Elasticsearch/OpenSearch as a *second* stateful system: Cassandra can't host advanced visibility |
| Team fit | The County already runs relational databases (the ledger is Postgres) | New skills: repair, compaction, tombstones |
| HA / DR | Managed Multi-AZ failover (tens of seconds; Temporal rides it out with retries); PITR | Native multi-node and multi-DC replication; backups are harder |
| Cost and complexity | Low: one managed service | Higher: ≥3–6 nodes per DC, plus expertise |
| Schema upgrades | `temporal-sql-tool` | `temporal-cassandra-tool` |

**Tradeoff accepted:** vertical scaling and single-primary failover, in exchange for operational simplicity and team fit. **Revisit** if volume grows ~10× (e.g., multi-state IOP consolidation), or if the County needs active-active multi-region.

**Also put Temporal Cloud on the table.** It removes persistence and cluster operations entirely, and at this volume it is often cheaper than staffing on-call for a self-hosted cluster. Data residency and procurement usually decide it.

## "Table stakes" for a production Temporal Service

**Topology and capacity**
- **Services:** Frontend, History, Matching and the internal Worker service run as separate deployments. History and Matching have ≥3 replicas across zones; Frontend runs behind an internal gRPC load balancer. The official Helm chart (or your own IaC) is a starting point; persistence is provided externally.
- **Shards:** `numHistoryShards` is chosen once and can never change. Pick 512 to 1,024 for this workload: headroom for growth without over-sharding a SQL store.
- **Load test** before go-live with production-shaped traffic at ×3 surge, using Temporal's load generator (`omes`). Size History and Matching CPU and database IOPS from the results.

**Persistence**
- Separate default and visibility databases.
- Size connection pools against `maxConns` × replicas.
- Backups with tested restore drills, PITR and encryption at rest. Monitor replication lag and storage growth.

**Security**
- **mTLS** for client-to-Frontend and inter-service traffic, with automated certificate rotation.
- **Authorization:** a ClaimMapper/Authorizer (JWT/OIDC) per namespace. Workers and CI/CD get least-privilege identities.
- **Payload codec** (AES-GCM), so PII (plates, names, addresses) is encrypted at rest in history.
  - The codec does **not** cover workflow IDs or search attributes, and we don't rely on it for UI summaries; worker logs never pass through it. Keep PII out of all of them: this design uses only opaque IDs and statuses, and a test asserts that no summary or worker log line on the plate path shows the plate, tag number or owner.
  - It also doesn't cover failure messages unless the failure converter encodes them (`EncodeCommonAttributes`).
- **Web UI** behind SSO, with a codec server so authorized users can decode. CLI access restricted and audited.

**Namespaces, retention and audit**
- Namespaces per environment (and per domain if needed). Set retention deliberately, e.g. 30 days after close.
- **Archival** of history and visibility to object storage (e.g., S3 with Object Lock) for the legal record. This is directly relevant to the County's litigation exposure.

**Configuration**
- Dynamic config is owned and version-controlled: namespace RPS limits, `limit.numPendingChildExecutions.error`, payload and history size limits.
- Task-queue rate limits are set through the API, with a recorded reason.
- Raise task-queue partitions only for a queue that sustains hundreds of tasks/s.

**Observability and operations**
- Server metrics in Prometheus with the community Grafana dashboards. Alert on persistence latency and errors, `resource_exhausted`, shard movement and task-queue backlog. Centralize structured logs.
- **Upgrade policy:** one minor version at a time, schema migration first, rolling restart, staging first. Stay on supported versions.
- **Runbooks** for persistence failover, a stuck shard or task queue, certificate expiry, and namespace failover (if multi-cluster).
- **DR:** at minimum a restore-from-backup runbook with a measured RTO/RPO. For a stricter RPO, use multi-cluster replication (Temporal Cloud offers multi-region namespaces).
