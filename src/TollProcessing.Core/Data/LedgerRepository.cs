using Dapper;
using Npgsql;
using TollProcessing.Core.Models;

namespace TollProcessing.Core.Data;

/// <summary>
/// Append-only, double-entry style ledger. Exactly-once *effect* on top of at-least-once activity execution:
/// <list type="number">
/// <item>One DB transaction writes the outcome row AND its ledger entries (no partial postings).</item>
/// <item>txn_outcomes.txn_id is the primary key; a retried post hits ON CONFLICT and only bumps post_attempts
///       (so the demo can show "N duplicate posts suppressed").</item>
/// <item>ledger_entries has UNIQUE (txn_id, entry_type) as a second guard.</item>
/// <item>No balance column is ever UPDATEd → no lost updates under concurrency; balances are SUM()s.</item>
/// </list>
/// </summary>
public sealed class LedgerRepository(NpgsqlDataSource db)
{
    public async Task<LedgerPostingResult> PostAsync(LedgerPostingRequest req, string workflowId, string runId, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        var t = req.Transaction;
        var (inserted, attempts) = await conn.QuerySingleAsync<(bool Inserted, int Attempts)>(new CommandDefinition(
            """
            INSERT INTO toll.txn_outcomes
              (txn_id, batch_id, kind, outcome, amount_cents, account_ref, external_ref, detail, reviewed_by, workflow_id, run_id)
            VALUES (@TxnId, @BatchId, @Kind, @Outcome, @Amount, @AccountRef, @ExternalRef, @Detail, @ReviewedBy, @WorkflowId, @RunId)
            ON CONFLICT (txn_id) DO UPDATE SET post_attempts = toll.txn_outcomes.post_attempts + 1
            RETURNING (xmax = 0) AS inserted, post_attempts
            """,
            new
            {
                TxnId = t.TransactionId,
                t.BatchId,
                Kind = req.Kind.ToString(),
                Outcome = req.Outcome.ToString(),
                Amount = t.AmountCents,
                req.AccountRef,
                req.ExternalRef,
                req.Detail,
                req.ReviewedBy,
                WorkflowId = workflowId,
                RunId = runId,
            },
            tx,
            cancellationToken: ct));

        var entries = 0;
        if (inserted)
        {
            foreach (var (type, debit, credit) in EntriesFor(req.Outcome, t.AmountCents))
            {
                entries += await conn.ExecuteAsync(new CommandDefinition(
                    """
                    INSERT INTO toll.ledger_entries (txn_id, batch_id, account_ref, entry_type, debit_cents, credit_cents, external_ref)
                    VALUES (@TxnId, @BatchId, @AccountRef, @Type, @Debit, @Credit, @ExternalRef)
                    ON CONFLICT (txn_id, entry_type) DO NOTHING
                    """,
                    new { TxnId = t.TransactionId, t.BatchId, req.AccountRef, Type = type, Debit = debit, Credit = credit, req.ExternalRef },
                    tx,
                    cancellationToken: ct));
            }
        }

        await tx.CommitAsync(ct);
        return new LedgerPostingResult(inserted, entries, attempts);
    }

    /// <summary>
    /// Paid:          TOLL_CHARGE (debit) + PAYMENT (credit)       → account nets to 0
    /// Invoiced:      TOLL_CHARGE (debit)                          → receivable outstanding until invoice is paid
    /// IopReceivable: IOP_RECEIVABLE (debit to the home agency)    → settled via IOP clearing
    /// WrittenOff:    TOLL_CHARGE (debit) + WRITE_OFF (credit)     → audited leakage with a reason
    /// </summary>
    private static IEnumerable<(string Type, long Debit, long Credit)> EntriesFor(TxnOutcome outcome, long amount) => outcome switch
    {
        TxnOutcome.Paid => [("TOLL_CHARGE", amount, 0), ("PAYMENT", 0, amount)],
        TxnOutcome.Invoiced => [("TOLL_CHARGE", amount, 0)],
        TxnOutcome.IopReceivable => [("IOP_RECEIVABLE", amount, 0)],
        TxnOutcome.WrittenOff => [("TOLL_CHARGE", amount, 0), ("WRITE_OFF", 0, amount)],
        _ => throw new ArgumentOutOfRangeException(nameof(outcome), outcome, null),
    };
}
