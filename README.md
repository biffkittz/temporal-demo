# Toll Authority transaction processing on Temporal (.NET)

A Temporal application, plus a runnable local demo, for the **County Toll Authority**. It ingests toll-plaza batch files, turns each record into a valid toll transaction, charges the customer or sends an invoice (or settles through the regional IOP Hub), and credits the ledger. It does this **exactly once in effect**, survives crashes and outages, and leaves a complete audit trail.

It addresses the customer's three problems directly:

| Customer problem | What fixes it here |
|---|---|
| Duplicate payments | One workflow per transaction (`txn-{id}`, RejectDuplicate) + payment idempotency key = transaction ID + content-hash file dedup |
| Lost credited payments | Charge result is durable in workflow history before the ledger write; the ledger post retries until it lands; DB constraints make it exactly-once |
| Flaky IOP Hub / 8-hour maintenance | Isolated task queue; `Retry-After` → `NextRetryDelay`, clamped so an early end is noticed within `IopMaxRetryInterval` (parked server-side); retry-as-poll for dispositions |
| Untrustworthy collections reporting | Per-transaction event history + search attributes + append-only ledger + automated gateway↔ledger reconciliation |

**Deliverables**

| Exercise item | Where |
|---|---|
| Working application and demo | this repo (`src/`, `docker-compose.yml`, `scripts/`) |
| Solution design (architecture, fan-out, retries, audit, versioning, customer Q&A) | [docs/solution-design.md](docs/solution-design.md) |
| Production readiness design (1–2 pages) | [docs/production-readiness.md](docs/production-readiness.md) |
| Self-hosted Temporal Service plan | [docs/self-hosted-temporal.md](docs/self-hosted-temporal.md) |
| Enablement artifact (footguns + readiness checklist + teaching note) | [docs/enablement-temporal-footguns.md](docs/enablement-temporal-footguns.md) |
| Three leadership slides | [docs/leadership-slides.md](docs/leadership-slides.md) (Marp) |
| Monitoring / logging / observability | [docs/observability.md](docs/observability.md) |
| "Things broke in prod" runbook | [docs/runbook.md](docs/runbook.md) |
| Safe evolution (patching + replay tests) | [docs/versioning.md](docs/versioning.md) |

---

## Architecture

```mermaid
flowchart LR
    SCH{{Temporal Schedule\nftp-poller}} --> P[FtpPollerWorkflow]
    P -- "child per file\nID = batch-sha256\nAbandon" --> B[BatchFileWorkflow]
    B -- "child per txn, pages ≤500\ncontinue-as-new ≤1000/run\nAbandon" --> T[TollTransactionWorkflow]
    T --> A1[toll-core: accounts / DMV / invoicing / ledger]
    T --> A2[toll-payments: gateway\nserver-side rate limit]
    T --> A3[toll-iop: IOP Hub\nRetry-After aware]
    B --> A4[toll-ingest: download, verify SHA-256,\nXSD, stage to Postgres]
    H((Reviewer)) -- "Update: SubmitPlateReview\n(validator)" --> T
```

- **Workflows** (task queue `toll-orchestration`): `FtpPollerWorkflow` (run by a Schedule), `BatchFileWorkflow` (one per file), `TollTransactionWorkflow` (one per toll transaction, including the human-in-the-loop plate review).
- **Five worker roles**, one image (`WORKER_ROLE`), each tuned for its workload: `orchestrator`, `ingest`, `payments`, `iop`, `core`.
- **External systems are simulated** in `mock-services`, with per-service fault injection. The FTP batch file service is simulated over HTTP (a confirmed design choice).
- **Postgres** holds the ledger, batch staging (claim-check) and the durable dedup constraints.

Full rationale: [docs/solution-design.md](docs/solution-design.md).

---

## Run the demo (step by step)

### Prerequisites
- **Windows + WSL2 Ubuntu** (or any Linux/macOS) with **Docker Engine or Docker Desktop** and **Compose v2** (`docker compose version`).
- About **4 CPU cores and 6 GB RAM** free for Docker.
- `bash`, `curl`, and `python3` **3.12+** (standard on Ubuntu 24.04; used only to format script output).
- *Optional:* **.NET 10 SDK**, only for running the tests (`dotnet test`). The demo itself builds inside Docker.

### 1. Get the code
```bash
git clone <this-repo-url> temporal-toll-demo
cd temporal-toll-demo
```

### 2. (Optional) choose host ports
Defaults are in [`.env`](.env). They deliberately avoid 7233/8233/5432 in case another Temporal dev server or Postgres is already running.

| Service | URL |
|---|---|
| Ops console (fault injection, file drops, plate review) | http://localhost:18080 |
| Temporal Web UI | http://localhost:18233 |
| Temporal gRPC (for a local `temporal` CLI) | `localhost:17233` |
| Postgres (`toll`/`toll`, db `toll`) | `localhost:15432` |
| Mock external services API | http://localhost:18081/chaos |

### 3. Start everything
```bash
scripts/demo.sh up
```
This builds the images (about 2 minutes the first time) and starts the Temporal dev server, Postgres, the mock services, the ops console and five worker roles. It then waits for health checks and runs the one-shot **bootstrap**, which registers the search attributes and creates the `ftp-poller` **Schedule**. It finishes by printing the URLs.

### 4. Drop some toll files and watch them flow
```bash
scripts/drop-files.sh 2 100        # 2 files x 100 transactions
```
- **Ops console** (http://localhost:18080): pipeline bars by `TollStatus`, batch table, reconciliation checks, the plate review queue.
- **Temporal UI** (http://localhost:18233): `FtpPollerWorkflow`, then `BatchFileWorkflow`, then `TollTransactionWorkflow` children. Open any `txn-…` workflow to see activity summaries, retries, the `GetView` query, and the `TollStatus`/`BatchId` search attributes.

### 5. Break things on purpose
```bash
scripts/scenario.sh                # lists the guided scenarios
scripts/scenario.sh iop-maintenance
```
Each scenario sets up a fault, tells you exactly what to look at, waits for Enter, then restores and reconciles. Run with `NONINTERACTIVE=1` to skip the pauses.

| Scenario | Shows |
|---|---|
| `happy-path` | Schedule → batch → per-transaction workflows → ledger |
| `iop-maintenance` | 8-hour IOP window (compressed): interop work parks via `Retry-After`; local traffic unaffected; drains afterwards |
| `duplicate-payment` | Gateway charges then hangs past StartToClose → retry gets the *original* charge (idempotency) → 0 duplicates |
| `rate-limit` | Gateway drops to 5/s during a surge: 429 + Retry-After; server-enforced task-queue rate limit; scaling doesn't breach it |
| `bad-files` | Checksum, truncated, schema, trailer, renamed duplicate, re-drop, batchId conflict → quarantine or duplicates, with reasons |
| `lost-credits` | Ledger DB stopped mid-run + 30% crash-after-commit → every charge credited exactly once |
| `worker-crash` | SIGKILL payment and orchestrator workers, restart the Temporal server → resumes, nothing lost |
| `plate-review` | Human-in-the-loop Update with validator; SLA timer expiry → audited write-off |
| `versioning` | Replay tests prove the v2 change (behind `Workflow.Patched`) is safe for v1 in-flight workflows; rolling deploy |

### 6. Check the books
```bash
scripts/reconcile.sh
```
This prints per-batch reconciliation, outcomes, ledger invariants (must be empty), file dispositions and the gateway↔ledger comparison.

### 7. Stop or reset
```bash
scripts/demo.sh down     # stop, keep all data (Temporal history, ledger, files) - `up` resumes where you left off
scripts/demo.sh reset    # stop and delete all data volumes
```

### Suggested 20-minute live walkthrough
1. `scripts/demo.sh up`, then open the console and the Temporal UI side by side.
2. `scenario.sh happy-path`: walk one `txn-…` history (summaries, search attributes, Query).
3. `scenario.sh duplicate-payment`: the legacy bug, reproduced and neutralized.
4. `scenario.sh lost-credits`: stop the DB; the reconciliation checks go yellow, then green.
5. `scenario.sh iop-maintenance`: show `nextAttemptScheduleTime` ≈ end of the window.
6. `scenario.sh plate-review`: a bad plate is rejected by the validator; a good one returns "Matched to account …".
7. `scenario.sh versioning`: replay tests, then the `TMPRL1100` story from [docs/versioning.md](docs/versioning.md).

---

## Scripts reference

All scripts are documented at the top of the file and print usage with `-h` or no arguments. They need only Docker, curl and python3; the `temporal` CLI runs inside the Temporal container.

| Script | Purpose |
|---|---|
| `scripts/demo.sh up\|status\|urls\|logs [svc]\|scale <role> <n>\|deploy\|down\|reset` | Stack lifecycle; `deploy` = rebuild + rolling restart of the workers |
| `scripts/drop-files.sh [files] [txns] \| --surge \| --corrupt MODE \| --duplicate MODE \| --mix L I [n] \| --list` | Generate batch files (good, corrupt, duplicate, traffic mix) |
| `scripts/chaos.sh status\|reset\|<svc> errors\|latency\|ratelimit\|outage <v>` and `gateway hang`, `iop disposition-delay`, `ledger fail-after-commit` | Fault injection (same controls as the console) |
| `scripts/review-plate.sh list\|show\|approve\|unreadable\|invalid` | Human-in-the-loop from the CLI (visibility query, Query, Update) |
| `scripts/reconcile.sh [batches]` | The collections report: proves no duplicates and no lost credits |
| `scripts/scenario.sh <name>` | Guided failure scenarios (above) |
| `scripts/export-histories.sh [query] [limit] [dir] \| --id <wf> <file>` | Export histories for replay tests |

Infrastructure faults are plain Docker: `docker compose stop postgres`, `docker compose kill worker-payments`, `docker compose restart temporal`.

### Configuration (`.env`)
- `PROCESSING_PROFILE=demo|production`. `demo` compresses business timers: plate review SLA 3 minutes (prod 48h), IOP polls every 5s (prod 15 min), deadline 30 minutes (prod 14 days). These values travel to workflows as **input** through the Schedule. Re-run `docker compose up -d bootstrap` to update the Schedule in place.
- `PAYMENTS_TQ_RATE_LIMIT` (default 20/s; the simulated gateway's contract is 25/s), `IOP_TQ_RATE_LIMIT`, `POLL_INTERVAL_SECONDS`.

---

## Repository layout

```
src/TollProcessing.Core/          workflows, activities, contracts, external-system clients (shared by all roles)
  Workflows/                      FtpPollerWorkflow, BatchFileWorkflow, TollTransactionWorkflow, ActivityProfiles
  Activities/                     Ingest (ftp), Core (accounts, DMV, invoicing, ledger, batch), Payments, IOP
  Clients/ExternalHttp.cs         HTTP status → Temporal retry semantics (429/503 Retry-After, non-retryable 4xx)
  Data/                           Postgres repositories (claim-check staging, idempotent ledger)
  Ingest/                         XSD + hardened parser (checksum, schema, trailer, seq checks; DTD/XXE off)
src/TollProcessing.Worker/        worker host: WORKER_ROLE → task queue(s); `bootstrap` creates the Schedule
src/TollProcessing.MockServices/  simulated file service, accounts, DMV, gateway, invoicing, IOP Hub + chaos
src/TollProcessing.OpsConsole/    demo control panel (faults, drops, pipeline, reconciliation, plate review)
tests/TollProcessing.Tests/       workflow tests (dev server + time-skipping), parser tests, replay tests
  Histories/v1/, v2/              histories recorded from earlier builds (replay safety gate)
db/init/001_schema.sql            ledger, staging, file events, reconciliation views
docker/Dockerfile                 one build, three runtime images (worker, mock, console)
docker-compose.yml                the whole demo
scripts/                          demo tooling (documented above)
docs/                             design, readiness, self-hosting, enablement, runbook, slides
```

## Tests

```bash
dotnet test tests/TollProcessing.Tests
```
There are 44 tests:
- **Workflow tests** run against a real Temporal dev server (the SDK downloads one, or uses `temporal` on your `PATH`) with stubbed activities. They cover the charge/decline/invoice paths, IOP polling and every disposition-deadline shape (pending, maintenance, hung poll), the Update and its validator, continue-as-new fan-out with idempotent re-dispatch, and quarantine.
- **The 48-hour review SLA** is verified in milliseconds on the **time-skipping** test server.
- **Parser tests** cover integrity, schema, trailer and XXE. **ExternalHttp tests** cover clamping of untrusted `Retry-After` values. **Attempt-deadline tests** check that a hung call (or stalled body) is abandoned before StartToClose, and, on the dev server with one worker slot, that a hung attempt hands its slot to the retry before the server times it out.
- **Replay tests** replay every history in `Histories/` against the current code.

## Troubleshooting

| Problem | Fix |
|---|---|
| `port is already allocated` | Change the port in `.env`, then `scripts/demo.sh up` |
| Workflows don't start after `up` | `docker compose logs bootstrap` (it must print "Created schedule"); re-run `docker compose up -d bootstrap` |
| Everything is slow under `--surge` | Expected on the single-shard SQLite dev server (WSL I/O). It is a functional demo, not a load test. |
| Want a clean slate | `scripts/demo.sh reset && scripts/demo.sh up` |
| Workflow tasks failing with "search attribute … is not defined" | You pointed workers at a server without the custom search attributes. Run the `bootstrap` service against it. |

## Monitoring, logging and observability (summary)

Every worker exposes Temporal SDK metrics in Prometheus format (orchestrator: http://localhost:19460/metrics). The signals that matter most:
- **schedule-to-start latency** for workflow tasks and per activity task queue
- **slots available** and **sticky cache** hit rate
- **workflow-task failures** (non-determinism after a deploy)
- **activity failures by type**

Layer **business reconciliation alerts** on top, such as `toll.invariant_violations` and charges not credited. Use replay-safe `Workflow.Logger` with workflow and activity IDs in scope, JSON logs in production, and OpenTelemetry tracing via `Temporalio.Extensions.OpenTelemetry`. Details and alert thresholds are in [docs/observability.md](docs/observability.md).
