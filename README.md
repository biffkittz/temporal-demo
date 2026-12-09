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
flowchart TB
    OPS(["Operator<br>ops console, scripts/"])
    SCH{{"Temporal Schedule<br>ftp-poller<br>every 10 s in the demo"}}

    subgraph WF["Workflows · orchestrator workers · queue toll-orchestration · no I/O"]
        P["FtpPollerWorkflow<br>one short run per tick"]
        B["BatchFileWorkflow<br>one per file<br>ID batch-{sha256}"]
        T["TollTransactionWorkflow<br>one per transaction<br>ID txn-{id}"]
    end
    REV(["Plate reviewer<br>ops console,<br>review-plate.sh"])

    subgraph ACT["Activities · each worker role polls its own task queue"]
        ING["ingest<br>queue toll-ingest<br><br>list ready files<br>download, verify, stage<br>archive or quarantine"]
        CORE["core<br>queue toll-core<br><br>load a page of<br>staged transactions<br>account, DMV lookups<br>invoice, ledger post"]
        PAY["payments<br>queue toll-payments<br><br>charge card on file<br>rate limit 20/s"]
        IOPW["iop<br>queue toll-iop<br><br>submit, poll disposition<br>honors Retry-After"]
    end

    subgraph SYS["Systems the activities call"]
        FS["Batch file service<br>FTP simulated<br>over HTTP"]
        PG[("Postgres<br>staging, ledger,<br>file claims")]
        ACC["Accounts"]
        DMV["DMV"]
        INV["Invoicing"]
        GW["Payment<br>gateway"]
        HUB["IOP Hub"]
    end

    SCH --> P
    P == "one child<br>per ready file" ==> B
    B == "one child per transaction,<br>started in pages<br>of up to 500" ==> T
    REV -- "Update<br>SubmitPlateReview" --> T
    OPS -- "drop files" --> FS
    OPS -- "inject faults" --> SYS

    P -.-> ING
    B -.-> ING
    B -.-> CORE
    T -.-> CORE
    T -.-> PAY
    T -.-> IOPW

    ING --> FS
    ING --> PG
    CORE --> PG
    CORE --> ACC
    CORE --> DMV
    CORE --> INV
    PAY --> GW
    IOPW --> HUB
```

**How to read it.** Thick arrows: a workflow starting child workflows. Dotted arrows: a workflow running activities on that worker role's task queue. Thin arrows: everything else, meaning the Schedule starting the poller, people acting, and activities calling systems over HTTP or SQL.

Every dotted arrow passes through the Temporal Service, which isn't drawn as a box. The workflow asks the Service to run an activity; the Service records that in the workflow's history and puts a task on the role's queue; a worker of that role picks it up, makes the call and reports the result back. That indirection makes each step durable and retryable. Workflow code does no I/O, so every call to a system starts at an activity worker.

### One file's journey
1. **Poll.** Every 10 seconds in the demo (`POLL_INTERVAL_SECONDS`), the Schedule starts a short `FtpPollerWorkflow`. An `ingest` activity lists the ready files, and the poller starts one `BatchFileWorkflow` per file. Its ID is `batch-{SHA-256 of the file}`, so the same content can't be processed twice at once.
2. **Stage.** An `ingest` activity downloads the file, checks its SHA-256, XSD schema and trailer, and writes every transaction as a row in Postgres. A bad file goes to quarantine. Only a summary (batch ID, counts and totals) enters workflow history, never the file's contents.
3. **Dispatch, in pages.** The batch then starts one `TollTransactionWorkflow` per transaction, a page at a time. A `core` activity reads the next page of up to 500 staged rows from Postgres, the workflow starts a child for each row, then reads the next page. After 1,000 children the workflow **continues-as-new**: it restarts as a fresh run with an empty history, carrying only a cursor (the last row dispatched). A 2,300-transaction file takes three runs: rows 1–1,000 (two pages), 1,001–2,000, then 2,001–2,300. Paging keeps each activity result, and the child starts sent to Temporal in one step, small. Continue-as-new keeps the history small, however big the file. The demo uses pages of 100 and 300 children per run, so small files show it too.
4. **Detach.** The batch waits only for each child to *start* (parent-close policy Abandon), not to finish. It is done in minutes even when some transactions wait days for the IOP Hub or a reviewer. It then marks the batch dispatched and moves the file to the archive.
5. **Settle each transaction.** Each `TollTransactionWorkflow` (ID `txn-{transaction ID}`) follows one path:
   - **Local tag:** `core` finds the account; `payments` charges the card on file, using the transaction ID as the idempotency key. With no card, or a decline, `core` sends an invoice instead. An unknown tag falls back to the plate.
   - **Plate only:** a low-confidence read first waits for a reviewer's `SubmitPlateReview` Update, for up to 48 hours (3 minutes in the demo). Then `core` finds the account by plate, or asks the DMV for the registered owner and invoices them.
   - **Another agency's tag:** `iop` submits it to the IOP Hub and polls for the home agency's decision, for up to 14 days (30 minutes in the demo).
   - Every path ends with a `core` activity posting the outcome (paid, invoiced, IOP receivable or written off) to the Postgres ledger.

### The parts
- **Five worker roles, one image** (`WORKER_ROLE`), each polling its own task queue so it scales and fails independently. The `toll-payments` and `toll-iop` queues have server-enforced rate limits, so a backlog can't flood the gateway or the hub.
- **`mock-services`** simulates every external system, with per-service fault injection. The batch file service is FTP simulated over HTTP (a confirmed design choice).
- **Postgres** holds the staged transactions, the ledger, file claims and events, and the reconciliation views.
- **The ops console** (and `scripts/`) drops files, injects faults, submits plate reviews, and shows progress and reconciliation.

Full rationale: [docs/solution-design.md](docs/solution-design.md).

---

## Run the demo (step by step)

### Prerequisites
- **Windows + WSL2 Ubuntu** (or any Linux/macOS) with **Docker Engine or Docker Desktop** and **Compose v2** (`docker compose version`).
- About **4 CPU cores and 6 GB RAM** free for Docker.
- `bash`, `curl`, and `python3` **3.12+** (standard on Ubuntu 24.04; used only to format script output).
- *Optional:* **.NET 10 SDK**, only for running the tests (`dotnet test`). The demo itself builds inside Docker.
- Run `scripts/doctor.sh` to check all of this, including free host ports. It installs nothing and prints the fix for anything missing; install steps are in [Developer setup](#developer-setup).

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
| `scripts/doctor.sh` | Check this machine: tools, versions, Docker resources, free host ports. Prints fixes; installs nothing |

Infrastructure faults are plain Docker: `docker compose stop postgres`, `docker compose kill worker-payments`, `docker compose restart temporal`.

### Configuration (`.env`)
- `PROCESSING_PROFILE=demo|production`. `demo` compresses business timers: plate review SLA 3 minutes (prod 48h), IOP polls every 5s (prod 15 min), deadline 30 minutes (prod 14 days). These values travel to workflows as **input** through the Schedule. Re-run `docker compose up -d bootstrap` to update the Schedule in place.
- `PAYMENTS_TQ_RATE_LIMIT` (default 20/s; the simulated gateway's contract is 25/s), `IOP_TQ_RATE_LIMIT`, `POLL_INTERVAL_SECONDS`.
- `DEMO_FAULTS=true` (set for the workers in `docker-compose.yml`) lets `scripts/chaos.sh ledger fail-after-commit` inject faults into our own ledger activity. The core worker reads the setting every 2 s in the background. Unset (as in production), the worker makes no chaos calls and no fault can be injected. When debugging the `core` role from your IDE, add `DEMO_FAULTS=true` if you want that fault.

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

## Developer setup

You need this only to change the code; the demo itself builds inside Docker.

### 1. Install the tools
- **Docker with Compose v2**, with about 4 CPUs and 6 GB RAM.
  - WSL2: [Docker Desktop](https://docs.docker.com/desktop/) for Windows with *Settings > Resources > WSL integration* turned on for your distro, or [Docker Engine](https://docs.docker.com/engine/install/ubuntu/) inside WSL.
  - Linux: [Docker Engine](https://docs.docker.com/engine/install/), then `sudo usermod -aG docker $USER` and log in again.
  - macOS: [Docker Desktop](https://docs.docker.com/desktop/).
- **bash, curl and python3 3.12+.** Ubuntu 24.04 or later: `sudo apt-get install -y curl python3`. macOS: `brew install bash python`. The scripts use Python 3.12 f-string syntax, so on older releases put a newer `python3` first on your `PATH`.
- **.NET 10 SDK:**
  ```bash
  curl -fsSL https://dot.net/v1/dotnet-install.sh | bash -s -- --channel 10.0
  echo 'export DOTNET_ROOT=$HOME/.dotnet PATH=$HOME/.dotnet:$PATH' >> ~/.bashrc
  ```
  macOS: `brew install --cask dotnet-sdk`. Other options: [Install .NET](https://learn.microsoft.com/dotnet/core/install/).
- *Optional:* the **temporal CLI**. The tests use it as their dev server when it's on your `PATH`, and otherwise download one on first run. Install with `brew install temporal` or `curl -sSf https://temporal.download/cli.sh | sh`.

On WSL2, clone the repo inside the Linux filesystem (for example `~/src`), not under `/mnt/c`. Builds and file I/O are much faster there.

### 2. Check the machine
```bash
scripts/doctor.sh
```
It checks everything above plus the host ports in `.env`, and prints the command or link that fixes anything missing. It installs and changes nothing. Exit code 1 means the demo can't run yet; a missing .NET SDK is only a warning.

### 3. Build and test
```bash
dotnet build TollProcessing.slnx
dotnet test tests/TollProcessing.Tests
```
See [Tests](#tests) for what they cover.

### 4. Debug one worker role from your IDE
Every role runs from the same project, `src/TollProcessing.Worker`, configured only by environment variables. To debug a role against the running demo, stop its container so your process gets all of that role's tasks. Then run the role with the demo's host ports (the defaults from `.env`):

```bash
scripts/demo.sh up                 # if it isn't running yet
docker compose stop worker-payments

WORKER_ROLE=payments \
TEMPORAL_ADDRESS=localhost:17233 \
POSTGRES_CONNECTION="Host=localhost;Port=15432;Database=toll;Username=toll;Password=toll;GSS Encryption Mode=Disable" \
MOCK_SERVICES_URL=http://localhost:18081 \
METRICS_BIND_ADDRESS=127.0.0.1:19480 \
dotnet run --project src/TollProcessing.Worker

# Ctrl-C when you're done, then give the role back to its container:
docker compose start worker-payments
```
- **In an IDE**, put the same variables on a run configuration for `src/TollProcessing.Worker`, and set breakpoints in `src/TollProcessing.Core`.
- **Roles:** `WORKER_ROLE` is `orchestrator`, `ingest`, `payments`, `iop` or `core` (comma-separate several). Each one's container is `worker-<role>`. Leave the container running if you'd rather share the work with it.
- **Breakpoints and timeouts:** pausing longer than an activity's StartToClose (10 to 15 seconds for most) makes Temporal time out that attempt and retry it. Pausing in workflow code past the 10-second workflow task timeout does the same for the workflow task. Both are expected.
- **Changing workflow code:** if you run the `orchestrator` role with changed workflow code, workflows already in flight replay against it. Read [docs/versioning.md](docs/versioning.md) before changing workflow logic.
- `PROCESSING_PROFILE` isn't needed: the timers reach workflows as input through the Schedule.

### 5. Put your change into the containers
```bash
scripts/demo.sh deploy                                   # rebuild the image, rolling-restart the workers
docker compose up -d --build ops-console mock-services   # only if you changed those
```

## Tests

```bash
dotnet test tests/TollProcessing.Tests
```
There are 48 tests:
- **Workflow tests** run against a real Temporal dev server (the SDK downloads one, or uses `temporal` on your `PATH`) with stubbed activities. They cover the charge/decline/invoice paths, IOP polling and every disposition-deadline shape (pending, maintenance, hung poll), the Update and its validator, continue-as-new fan-out with idempotent re-dispatch, quarantine, and that no activity summary or worker log line shows a plate, tag number or owner name.
- **The 48-hour review SLA** is verified in milliseconds on the **time-skipping** test server.
- **Parser tests** cover integrity, schema (including a file whose root is in another namespace), trailer and XXE. **ExternalHttp tests** cover clamping of untrusted `Retry-After` values. **Attempt-deadline tests** check that a hung call (or stalled body) is abandoned before StartToClose, and, on the dev server with one worker slot, that a hung attempt hands its slot to the retry before the server times it out.
- **Replay tests** replay every history in `Histories/` against the current code.

## Troubleshooting

| Problem | Fix |
|---|---|
| `port is already allocated` | `scripts/doctor.sh` shows which port. Change it in `.env`, then `scripts/demo.sh up` |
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
