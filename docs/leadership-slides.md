---
marp: true
theme: default
paginate: true
size: 16:9
style: |
  section { font-family: "Segoe UI", system-ui, sans-serif; font-size: 22px; padding: 48px 64px; }
  h1 { color: #0f766e; font-size: 38px; margin-bottom: 8px; }
  h3 { color: #374151; margin-top: 6px; }
  table { font-size: 18px; }
  strong { color: #0f766e; }
  .small { font-size: 15px; color: #6b7280; }
---

# Collections you can defend in court

### The problem: County Toll Authority transaction processing

| What's happening | Why (root cause) | Business impact |
|---|---|---|
| **Customers charged twice** | Payment retried after a timeout; files processed twice | Refunds, complaints, legal exposure |
| **Payments taken but never credited** | Charge and ledger post aren't durably linked; crash in between | Customers chased for money they paid |
| **Interop tolls stall or fail** | Synchronous dependency on a flaky IOP Hub (8-hour monthly outage) | Lost revenue, manual rework |
| **Reports can't be trusted** | No per-transaction record of what happened and why | Litigation; no defensible audit trail |

**The common cause:** the pipeline's *state* lives in fragile processes and scripts. When anything fails mid-way, the system forgets where it was.

<p class="small">~500K transactions/day; holiday peaks ~3×. Every toll needs a provable outcome: paid, invoiced, receivable from another agency, or written off with a reason.</p>

---

# Every toll becomes a durable, auditable process

- **One durable workflow per transaction** on Temporal. If a server, deploy or network fails mid-way, it resumes at the exact step. **Nothing is forgotten.**
- **Charged exactly once:** the transaction ID is the payment's idempotency key, and the ledger enforces one posting per transaction.
- **Never lost:** the payment result is saved *before* the ledger write, which retries until the ledger accepts it.
- **IOP outages absorbed:** interop tolls wait out the maintenance window and resume automatically. Local traffic is unaffected.
- **Humans in the loop:** unreadable plates go to a review queue with an SLA. Every decision is recorded.
- **Full audit trail** per transaction, plus automated **gateway ↔ ledger reconciliation**.

| Demo fault injected (local, compressed time) | Result |
|---|---|
| Gateway charges then times out; payment worker killed mid-charge | **0 duplicate charges**; every retry returned the original charge |
| Ledger DB down mid-run + 30% "crash after commit" | **0 lost credits**; charges = ledger payments, to the cent |
| IOP Hub maintenance window; corrupt and duplicate files | **0 failed transactions**; bad files quarantined with reasons |

---

# Path to production

| Phase | What | Exit criteria |
|---|---|---|
| **1. Shadow** (4–6 wks) | One plaza; Temporal runs in parallel, posting to a shadow ledger | Daily reconciliation: 0 unexplained differences |
| **2. Pilot** (4 wks) | Temporal authoritative for that plaza; legacy as fallback | 0 duplicate charges, 0 uncredited payments, SLA met |
| **3. Roll-out** | Plaza by plaza, then IOP traffic | Holiday load test at 3× passed |

**Decisions needed from the County**
- **Hosting:** Temporal Cloud (fastest, no cluster to run) or self-hosted on managed PostgreSQL (more control, needs a platform on-call team)
- Confirm the **payment gateway supports idempotency keys** and its rate limit; get the **IOP Hub's API/SLA** details
- **Record retention** for legal hold (drives archival); **plate-review staffing** and SLA

**Risks and mitigations:** team ramp-up → enablement plus runbooks in this repo · cut-over errors → shadow plus reconciliation gates · new platform ops → Cloud, or a sized self-hosted plan with alerts from day one

**KPIs:** reconciliation breaks (target 0) · time from toll to posted · write-off rate by reason · IOP receivable age
