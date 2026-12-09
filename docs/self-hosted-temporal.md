# Self-hosted Temporal Service plan (high level)

## How Temporal makes this application durable

- **Record, then act.**
  - **Commands:** workflow code issues commands (run an activity, start a timer, start a child). The History service appends each one to the execution's event history and commits the new state *together with* the tasks it triggers, in one database transaction (a transactional outbox).
  - **Results:** the Service records each result (activity completed or failed, timer fired, Update accepted) *before* the workflow sees it.
  - The history, not any process's memory, is the source of truth.
- **Workers are stateless and replaceable.** A worker that dies mid-transaction loses nothing. Another worker replays the history to rebuild the workflow's state *deterministically*, and continues from the exact line where it stopped. Once an activity completes, its result is in history, so replay never calls it again. That's why the demo survives `docker compose kill` and a Temporal restart with zero reconciliation breaks.
- **Timers, retries and schedules live in the Service.** These are durable server-side timer tasks that cost no threads and survive deploys:
  - the 48-hour review SLA
  - the 14-day IOP deadline
  - the retries through an 8-hour maintenance window
  - the `ftp-poller` Schedule
- **Task queues are durable buffers.** A surge or a downstream outage becomes a backlog that drains at a controlled rate. It never becomes dropped work.
- **Server hosts are replaceable too.** Each history shard has one owner at a time, fenced by a range ID. If a host dies, other hosts take over its shards and resume from the database.

**Applied to the County's problems:**
- **Payments taken but never credited:** the gateway's answer is in history before `Ledger.Post` is scheduled. The post is retried until it lands, whatever crashes in between.
- **Customers charged twice:** once the charge activity has completed, its result is in history, so replay never charges again. If a worker dies after the gateway charged but before it reported back, the retry reuses the idempotency key and gets the original charge back.
- **Files or transactions processed twice:** Temporal allows only one *open* execution per workflow ID, so `batch-{sha256}` (per file content) and `txn-{id}` (per transaction) stop concurrent duplicates. `txn-{id}` also uses `RejectDuplicate`, which blocks re-runs through the retention period. Postgres keys (`UNIQUE(content_sha256)`, the transaction primary keys) hold after that.
- **Flaky IOP Hub:** an outage is a pending retry timer, not a failed job.
- **Collections reporting:** each transaction's history and status is its audit trail while it's retained; the County's own tables are the permanent record.

**What Temporal does *not* do for you:** make side effects exactly-once. Activities are at-least-once: a worker can charge the card and die before reporting it. That's why the payment gateway gets idempotency keys and the ledger has UNIQUE constraints. Temporal guarantees the call *eventually happens*; idempotency guarantees it *happens once*.

## Persistence selection

**Recommendation for the County: managed PostgreSQL 16.**
- **Default store:** a managed HA service (e.g., Amazon RDS or Aurora PostgreSQL, Azure Database for PostgreSQL Flexible Server) with Multi-AZ, PITR and automated backups. Temporal tests PostgreSQL 13.18, 14.15, 15.10 and 16.6. Versions 13 and 14 are past community end of life (November 2025 and November 2026), so start on 16.
- **Visibility:** its own PostgreSQL instance, using SQL advanced visibility (PostgreSQL 12+). It supports the custom search attributes and count queries this app relies on (`TollStatus`, `BatchId`, …). A separate instance means the ops console's list and count queries can't compete with History for IOPS.
- **MySQL 8.0** is also supported for both stores. PostgreSQL wins because the County's ledger already runs on it.
- **Not SQLite:** that's what the demo's dev server uses. Temporal supports it only for development and testing.

| Driver | PostgreSQL | Cassandra |
|---|---|---|
| Throughput | One primary; scales vertically. Holiday peak: ~40 txns/s ≈ 1–1.5K history events/s (28–39 events per transaction in the recorded histories). That's an estimated ~600 state transitions/s (~15 per transaction, modeled from the same histories), more while IOP dispositions are being polled. A modest load; the load test measures the real number. | Scales horizontally, far past what we need |
| Visibility | SQL advanced visibility in the same engine | Needs Elasticsearch/OpenSearch as a *second* stateful system: Cassandra can't host advanced visibility |
| Team fit | The County already runs Postgres for the ledger | New skills: repair, compaction, tombstones |
| HA / DR | Managed failover in about 1–2 min; Temporal's services and workers retry through it. Point-in-time restore | Native multi-node and multi-DC replication; consistent backups are harder |
| Cost and complexity | Low: one managed service | Higher: ≥3 nodes per data center, plus expertise |
| Schema upgrades | `temporal-sql-tool` | `temporal-cassandra-tool` |

**Tradeoff accepted:** vertical scaling and single-primary failover, in exchange for operational simplicity and team fit. **Revisit** if volume grows ~10× (e.g., multi-state IOP consolidation), or if the County needs active-active multi-region.

**Visibility growth path:** Temporal recommends Elasticsearch or OpenSearch for high-volume visibility. If list and count queries slow down, migrate with Dual Visibility. It writes only *new* visibility data to both stores and doesn't copy existing records. So run in dual mode for one retention period, and until every execution started before the switch has closed, before moving reads to the new store.

**Also put Temporal Cloud on the table.** It removes persistence and cluster operations entirely, including the on-call rotation for them. Data residency and procurement usually decide it.

## "Table stakes" for a production Temporal Service

What we require before go-live. Temporal's production checklist sets the bar: plan for spikes, not averages, and prove availability under load and during upgrades.

**Topology and capacity**
- **Services:** Frontend, History, Matching and the internal Worker service run as separate deployments. The internal Worker service runs Temporal's own system workflows; it is not our application workers. Run ≥3 replicas of each, one per zone (the internal Worker service can run 2). The official Helm chart (or your own IaC) is a starting point; persistence is provided externally.
- **Frontend load balancing:** a private load balancer in front of the Frontend.
  - A plain L4 balancer (a Kubernetes ClusterIP, a TCP network load balancer) works. The Frontend closes each client connection after about 5 minutes (`frontend.keepAliveMaxConnectionAge`, ±10% jitter), so clients reconnect and spread out.
  - A gRPC-aware L7 balancer spreads individual requests, but isn't required.
  - The .NET SDK (1.22) doesn't balance across Frontends on its own unless `DnsLoadBalancing` is set on the connection.
- **Shards:** `numHistoryShards` is fixed when the cluster is created; changing it means a new cluster and a migration. Pick 512 to 1,024 for this workload: headroom for growth without over-sharding a SQL store.
- **Load test** before go-live with production-shaped traffic at 2× the holiday peak (~80 txns/s), using Temporal's load generator (`omes`). Size History and Matching CPU and database IOPS from the results.

**Persistence operations**
- Default and visibility stores on separate instances.
- **Connection pools:** every server pod (Frontend, History, Matching, internal Worker) opens its own pool of up to `maxConns` connections to each store, and the pools add up. With the topology above, 11 pods (3 Frontend, 3 History, 3 Matching, 2 internal Worker) at `maxConns: 20` can open 220 connections to the default store, more than stock PostgreSQL's `max_connections` of 100 (managed services set their own default). Set `max_connections` on each instance above the total for the pods that use it, with headroom for admin tools, monitoring and schema migrations, and recheck it whenever you add pods.
- Backups with tested restore drills, PITR and encryption at rest. Monitor replication lag and storage growth.

**Security**
- **mTLS** for client-to-Frontend and inter-service traffic, with automated certificate rotation.
- **Authorization.** mTLS proves *who* is calling; it doesn't limit *what* they can do. With no Authorizer configured, Temporal uses a no-op one that allows every API call. Any client with a valid certificate can start, signal, terminate or reset any workflow, and change or delete namespaces. Two server plugins close that gap:
  - The **ClaimMapper** turns the caller's credentials into roles. The built-in JWT ClaimMapper reads the bearer token in the `authorization` header and checks its signature against the identity provider's published keys (JWKS). It then reads the token's `permissions` claim, a list like `["toll-prod:write", "toll-staging:admin"]`.
  - The **Authorizer** decides each call from those roles. The built-in one allows read-only calls for `read`, everything except admin calls (namespace changes, search attributes, cluster operations) for `write`, and everything for `admin`. `temporal-system:<role>` grants a role across the whole cluster; the Web UI needs `temporal-system:read` to load.
  - Both are switched on in server config, with no code: `global.authorization` with `authorizer: default`, `claimMapper: default` and the identity provider's JWKS URL under `jwtKeyProvider.keySourceURIs`.
- **Least privilege, and where the built-in Authorizer stops.** People who investigate get `read`; on-call engineers get `write`; `admin` stays with the platform team and CI/CD for non-prod.
  - Workers need `write`, because polling for tasks is a write call. With the built-in Authorizer that also lets a worker's identity terminate or reset workflows. The token format accepts a `worker` permission, but the built-in Authorizer ranks it below `read`, so it grants nothing. Confining workers to polling and completing tasks takes a custom Authorizer.
  - Workers get their tokens from the identity provider (client-credentials flow) and refresh them before they expire. The .NET client sends the token through `ApiKey` (as `Authorization: Bearer …`), which can be updated while the worker runs.
- **Payload codec** (AES-GCM), so PII (plates, names, addresses) is encrypted at rest.
  - The codec encrypts payloads: workflow and activity inputs and results, Query and Update data, and user metadata (the summaries and details shown in the UI).
  - It can't reach workflow IDs, search attributes, workflow and activity type names, task queue names, or worker logs. Failure messages and stack traces are covered only when the failure converter encodes them (`EncodeCommonAttributes`).
  - Keep PII out of all of those, and out of summaries too, as defense in depth. This design uses only opaque IDs and statuses, and a test asserts that no summary or worker log line on the plate path shows the plate, tag number or owner.
- **Web UI** behind SSO, with a codec server so authorized users can decode. CLI access restricted and audited.

**Environments, namespaces, retention and audit**
- **Prod gets its own cluster and database.** Non-prod environments run on another cluster, so load tests, upgrade rehearsals and schema migrations never touch prod. Within a cluster, use a namespace per environment (and per domain if needed).
- Set retention deliberately, e.g. 30 days after close.
- **The legal record is the County's own tables** (`toll.ledger_entries`, `toll.txn_outcomes`, `toll.file_events`), not Temporal history. Self-hosted Archival is experimental, so nothing depends on it; revisit once it isn't.

**Configuration**
- Dynamic config is owned, version-controlled and code-reviewed: namespace RPS limits, `limit.numPendingChildExecutions.error` (default 2,000), and payload and history size limits (51,200 events or 50 MB per history).
- Task-queue rate limits are set through the API, with a recorded reason.
- Raise task-queue partitions only for a queue that sustains hundreds of tasks/s.

**Upgrades**
- One minor version at a time; patch versions can be skipped.
- Schema first: run `temporal-sql-tool` on both the default and the visibility schema, then roll out the binaries with a rolling restart. Roll back binaries, never the schema.
- Some PostgreSQL visibility schema updates rebuild the table (those for 1.30 and 1.31): keep free space of up to twice the visibility table's size.
- Upgrade the non-prod cluster first. Stay on supported versions.

**Observability, runbooks and DR**
- Server metrics in Prometheus with the community Grafana dashboards. Alert on persistence latency and errors, `resource_exhausted`, shard movement and task-queue backlog age. Centralize structured logs.
- **Runbooks** for database failover, a stuck shard or task queue, and certificate expiry.
- **DR:**
  - At minimum, a restore-from-backup runbook with a measured RTO/RPO.
  - Restore the default and visibility stores to the same point in time, or visibility will disagree with the executions.
  - A restore rewinds every execution to that point. Activities that ran since then run again, which idempotency keys make safe. Executions started since then are gone, so reconcile against the County's tables afterwards.
  - Multi-cluster replication is experimental and asynchronous. A tight RPO argues for Temporal Cloud and its replicated namespaces.
