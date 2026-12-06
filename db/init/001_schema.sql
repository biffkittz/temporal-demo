-- ════════════════════════════════════════════════════════════════════════════════════════════════════════════
-- County Toll Authority - ledger & batch bookkeeping (demo schema)
--
-- Design rules:
--  * Every write performed by an activity is idempotent, enforced by a UNIQUE constraint, because activities
--    are at-least-once. Temporal guarantees the write *eventually happens*; the DB guarantees it *happens once*.
--  * The ledger is append-only. Nothing UPDATEs a balance; balances are SUM()s. No lost updates.
--  * These constraints outlive Temporal's namespace retention, so dedup still holds months later.
-- ════════════════════════════════════════════════════════════════════════════════════════════════════════════

CREATE SCHEMA IF NOT EXISTS toll;

-- One row per accepted batch file. content_sha256 UNIQUE catches renamed re-sends; batch_id PK catches
-- "same batch id, different content" conflicts (quarantined for a human).
CREATE TABLE toll.batch_files (
    batch_id            text        PRIMARY KEY,
    content_sha256      char(64)    NOT NULL UNIQUE,
    file_name           text        NOT NULL,
    plaza_id            text        NOT NULL,
    txn_count           int         NOT NULL,
    total_amount_cents  bigint      NOT NULL,
    status              text        NOT NULL CHECK (status IN ('STAGED', 'DISPATCHED', 'ARCHIVED')),
    workflow_id         text        NOT NULL,
    dispatched_count    int,
    staged_at           timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now()
);

-- Claim-check for the file contents: workflows pass (batch_id, seq) cursors, never the file itself.
CREATE TABLE toll.staged_transactions (
    txn_id              text        PRIMARY KEY,
    batch_id            text        NOT NULL REFERENCES toll.batch_files (batch_id),
    seq                 int         NOT NULL,
    plaza_id            text        NOT NULL,
    lane                int         NOT NULL,
    occurred_at         timestamptz NOT NULL,
    vehicle_class       int         NOT NULL,
    amount_cents        bigint      NOT NULL,
    transponder_id      text,
    transponder_agency  text,
    plate_number        text,
    plate_state         text,
    plate_confidence    double precision,
    image_ref           text,
    UNIQUE (batch_id, seq)
);

-- Audit trail for every file disposition (archived / quarantined / duplicate) with the reason.
CREATE TABLE toll.file_events (
    id                  bigserial   PRIMARY KEY,
    file_name           text        NOT NULL,
    content_sha256      text        NOT NULL,
    event               text        NOT NULL,
    reason              text        NOT NULL,
    batch_id            text,
    workflow_id         text,
    created_at          timestamptz NOT NULL DEFAULT now(),
    UNIQUE (file_name, content_sha256, event)
);

-- Final disposition of every toll transaction (exactly one row per txn). post_attempts > 1 means an
-- at-least-once retry reached the DB again and was absorbed - i.e. a duplicate that did NOT happen.
CREATE TABLE toll.txn_outcomes (
    txn_id              text        PRIMARY KEY,
    batch_id            text        NOT NULL,
    kind                text        NOT NULL,
    outcome             text        NOT NULL CHECK (outcome IN ('Paid', 'Invoiced', 'IopReceivable', 'WrittenOff')),
    amount_cents        bigint      NOT NULL,
    account_ref         text        NOT NULL,
    external_ref        text,
    detail              text        NOT NULL,
    reviewed_by         text,
    workflow_id         text        NOT NULL,
    run_id              text        NOT NULL,
    post_attempts       int         NOT NULL DEFAULT 1,
    completed_at        timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ON toll.txn_outcomes (batch_id);

-- Append-only double-entry ledger.
CREATE TABLE toll.ledger_entries (
    entry_id            bigserial   PRIMARY KEY,
    txn_id              text        NOT NULL,
    batch_id            text        NOT NULL,
    account_ref         text        NOT NULL,
    entry_type          text        NOT NULL CHECK (entry_type IN ('TOLL_CHARGE', 'PAYMENT', 'IOP_RECEIVABLE', 'WRITE_OFF')),
    debit_cents         bigint      NOT NULL DEFAULT 0,
    credit_cents        bigint      NOT NULL DEFAULT 0,
    external_ref        text,
    created_at          timestamptz NOT NULL DEFAULT now(),
    UNIQUE (txn_id, entry_type)
);
CREATE INDEX ON toll.ledger_entries (account_ref);

-- ── Reporting / reconciliation views ────────────────────────────────────────────────────────────────────────

CREATE VIEW toll.account_balances AS
SELECT account_ref, sum(debit_cents) AS debits_cents, sum(credit_cents) AS credits_cents,
       sum(debit_cents - credit_cents) AS balance_cents
FROM toll.ledger_entries
GROUP BY account_ref;

-- Per batch: how many transactions are settled vs still in flight. in_flight > 0 is normal (IOP waits,
-- plate reviews); it is NOT "lost" - each one is a running workflow you can find by BatchId.
CREATE VIEW toll.batch_reconciliation AS
SELECT b.batch_id, b.file_name, b.status, b.txn_count,
       count(o.txn_id)                                        AS settled,
       b.txn_count - count(o.txn_id)                          AS in_flight,
       count(*) FILTER (WHERE o.outcome = 'Paid')             AS paid,
       count(*) FILTER (WHERE o.outcome = 'Invoiced')         AS invoiced,
       count(*) FILTER (WHERE o.outcome = 'IopReceivable')    AS iop,
       count(*) FILTER (WHERE o.outcome = 'WrittenOff')       AS written_off,
       b.total_amount_cents,
       coalesce(sum(o.amount_cents), 0)                       AS settled_amount_cents,
       coalesce(sum(o.post_attempts - 1), 0)                  AS duplicate_posts_suppressed,
       b.staged_at
FROM toll.batch_files b
LEFT JOIN toll.txn_outcomes o ON o.batch_id = b.batch_id
GROUP BY b.batch_id;

-- Invariant checks: every query below must return zero rows. Used by scripts/reconcile.sh.
CREATE VIEW toll.invariant_violations AS
SELECT 'outcome without ledger entries' AS violation, o.txn_id
FROM toll.txn_outcomes o
WHERE NOT EXISTS (SELECT 1 FROM toll.ledger_entries e WHERE e.txn_id = o.txn_id)
UNION ALL
SELECT 'Paid without exactly one PAYMENT entry', o.txn_id
FROM toll.txn_outcomes o
WHERE o.outcome = 'Paid'
  AND (SELECT count(*) FROM toll.ledger_entries e WHERE e.txn_id = o.txn_id AND e.entry_type = 'PAYMENT') <> 1
UNION ALL
SELECT 'staged txn without batch', s.txn_id
FROM toll.staged_transactions s
WHERE NOT EXISTS (SELECT 1 FROM toll.batch_files b WHERE b.batch_id = s.batch_id);
