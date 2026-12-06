# Self-hosted Temporal Service plan (high level)

## How Temporal makes this application durable

- **Event-sourced state.** Every step of a workflow is recorded as an event before the next step happens: activity scheduled, completed or failed; timer started or fired; Update accepted; child started. The Temporal Service persists that history, and only then is the step acknowledged.
- **Workers are stateless and replaceable.** A worker that dies mid-transaction loses nothing. Another worker picks up the next task, replays the history to rebuild the workflow's in-memory state *deterministically*, and continues from the exact line of code where things stopped. That's why the demo survives `docker compose kill` and a Temporal restart with zero reconciliation breaks.
- **Timers and retries live in the service, not in your process.** A 48-hour review SLA, a 14-day IOP deadline and the retry timers of an 8-hour maintenance window are durable server-side timers. They cost no threads and survive deploys.
- **Task queues are durable buffers.** A surge or a downstream outage becomes a backlog that drains at a controlled rate. It never becomes dropped work.
- **What Temporal does *not* do for you:** make side effects exactly-once. Activities are at-least-once. That's why the payment gateway gets idempotency keys and the ledger has UNIQUE constraints. Temporal guarantees the call *eventually happens*; idempotency guarantees it *happens once*.

## Persistence selection

**Recommendation for the County: PostgreSQL** for the default store, ideally a managed HA service (e.g., Aurora/RDS PostgreSQL or Azure Database for PostgreSQL Flexible Server) with Multi-AZ, PITR and automated backups. Visibility goes in a *separate* PostgreSQL database (SQL advanced visibility). Move visibility to Elasticsearch/OpenSearch only if list or count queries become heavy.

| Driver | PostgreSQL / MySQL | Cassandra |
|---|---|---|
| Throughput ceiling | Single writer per cluster. Comfortably handles thousands of state transitions/s on a well-sized instance, well above our ~1–1.5K events/s holiday peak. | Scales horizontally to very high throughput |
| Operational familiarity | The County already runs relational databases (the ledger is Postgres) | New skill set (repair, compaction, tombstones) |
| HA / DR | Managed Multi-AZ failover (tens of seconds of unavailability; Temporal rides it out with retries), PITR backups | Multi-node or multi-DC replication natively; backups are harder |
| Cost and complexity | Low; one managed service | Higher; ≥3–6 nodes per DC plus expertise |
| Upgrade path | `temporal-sql-tool` schema migrations | `temporal-cassandra-tool` |

**Tradeoff accepted:** vertical scaling limits and single-primary failover, in exchange for operational simplicity and team fit. **Revisit** if volume grows by about 10× (multi-state IOP consolidation) or the County needs active-active multi-region. Also put **Temporal Cloud** on the table. It removes persistence and cluster operations entirely, and at this volume it is often cheaper than staffing on-call for a self-hosted cluster. Data residency and procurement usually drive that decision.

## "Table stakes" for a production Temporal Service

**Topology and capacity**
- Run the four services (Frontend, History, Matching, internal Worker) as separate deployments with ≥3 replicas each, spread across availability zones, via the official Helm chart or IaC.
- **`numHistoryShards` is chosen once and can never change.** Pick 512 to 1,024 for this workload, giving growth headroom without over-sharding a SQL store.
- Load test before go-live with production-shaped traffic (×3 surge) using Temporal's load generators (e.g., `omes`). Size History and Matching CPU and persistence IOPS from the results.

**Persistence**
- Separate default and visibility databases. Connection pool limits are sized against `maxConns` × replicas.
- Backups with tested restore drills, PITR, encryption at rest, and monitoring on replication lag and storage growth.

**Security**
- mTLS for client-to-frontend and for inter-service traffic, with certificate rotation automated.
- Authorization: a ClaimMapper/Authorizer (JWT/OIDC) per namespace. CI/CD and workers get least-privilege identities.
- A payload codec (AES-GCM) so PII (plates, names, addresses) is encrypted at rest in history. Run a codec server for the Web UI, behind SSO.
- Web UI behind SSO; CLI access restricted and audited.

**Namespaces, retention and audit**
- Namespaces per environment (and per domain if needed). Retention set deliberately, e.g. 30 days.
- **Archival** (history and visibility to object storage, e.g. S3 with Object Lock) for the legal record. This is directly relevant to the County's litigation exposure.

**Configuration**
- Dynamic config is owned and version-controlled: namespace RPS limits, `limit.numPendingChildExecutions`, payload and history size limits, matching partitions for hot task queues (`toll-orchestration`, `toll-payments`).

**Observability and operations**
- Server metrics in Prometheus with the community Grafana dashboards. Alerts on persistence latency and errors, `resource_exhausted`, shard movement, and task-queue backlog. Structured logs centralized.
- An upgrade policy: one minor version at a time, schema migration first, rolling restart, run in staging first, and keep up with supported versions.
- Runbooks for persistence failover, a stuck shard or task queue, namespace failover (if multi-cluster), and certificate expiry.
- DR: at minimum, a restore-from-backup runbook with a measured RTO/RPO. For stricter RPO, use multi-cluster replication (Temporal Cloud offers multi-region namespaces).
