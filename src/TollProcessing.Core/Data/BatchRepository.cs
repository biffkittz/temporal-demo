using Dapper;
using Npgsql;
using NpgsqlTypes;
using TollProcessing.Core.Ingest;
using TollProcessing.Core.Models;

namespace TollProcessing.Core.Data;

public enum ClaimOutcome
{
    /// <summary>First time we see this content: claimed.</summary>
    Claimed,

    /// <summary>Claimed earlier by this same (content-addressed) workflow; staging is resumed idempotently.</summary>
    Resumed,

    /// <summary>Identical content already dispatched/archived (renamed re-drop, or re-drop after Temporal retention).</summary>
    Duplicate,

    /// <summary>Same batchId but DIFFERENT content - needs a human, never auto-process.</summary>
    Conflict,
}

public sealed record ClaimResult(ClaimOutcome Outcome, string? ExistingFileName);

/// <summary>An earlier run's disposition of the same content (ARCHIVED, QUARANTINED or DUPLICATE).</summary>
public sealed record PriorDisposition(string FileName, string Event, string? BatchId);

/// <summary>The content's row in toll.batch_files, if it was ever claimed.</summary>
public sealed record PriorClaim(string BatchId, string Status, int TxnCount);

/// <summary>What earlier runs did with a file's content. Both null means no run ever handled it.</summary>
public sealed record PriorHandling(PriorDisposition? Disposition, PriorClaim? Claim);

/// <summary>
/// Postgres-backed batch bookkeeping. The UNIQUE constraints here are the durable dedup layer that outlives
/// Temporal's namespace retention period (workflow-id uniqueness only holds while history is retained).
/// </summary>
public sealed class BatchRepository(NpgsqlDataSource db)
{
    public async Task<ClaimResult> ClaimAsync(ParsedBatch batch, string contentSha256, string fileName, string workflowId, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        var inserted = await conn.ExecuteAsync(new CommandDefinition(
            """
            INSERT INTO toll.batch_files (batch_id, content_sha256, file_name, plaza_id, txn_count, total_amount_cents, status, workflow_id)
            VALUES (@BatchId, @Sha, @FileName, @PlazaId, @Count, @Total, 'STAGED', @WorkflowId)
            ON CONFLICT DO NOTHING
            """,
            new { batch.BatchId, Sha = contentSha256, FileName = fileName, batch.PlazaId, Count = batch.Transactions.Count, Total = batch.TotalAmountCents, WorkflowId = workflowId },
            cancellationToken: ct));
        if (inserted == 1)
        {
            return new ClaimResult(ClaimOutcome.Claimed, null);
        }

        var existing = (await conn.QueryAsync<(string BatchId, string Sha, string FileName, string Status)>(new CommandDefinition(
            "SELECT batch_id, content_sha256, file_name, status FROM toll.batch_files WHERE batch_id = @BatchId OR content_sha256 = @Sha",
            new { batch.BatchId, Sha = contentSha256 },
            cancellationToken: ct))).ToList();

        var sameContent = existing.FirstOrDefault(e => e.Sha == contentSha256);
        if (sameContent != default)
        {
            return sameContent.Status == "STAGED"
                ? new ClaimResult(ClaimOutcome.Resumed, sameContent.FileName)
                : new ClaimResult(ClaimOutcome.Duplicate, sameContent.FileName);
        }

        return new ClaimResult(ClaimOutcome.Conflict, existing.FirstOrDefault().FileName);
    }

    /// <summary>Bulk insert via unnest(); ON CONFLICT makes re-staging after a retry a no-op.</summary>
    public async Task<int> InsertStagedAsync(IReadOnlyList<TollTransaction> rows, CancellationToken ct)
    {
        if (rows.Count == 0)
        {
            return 0;
        }

        await using var cmd = db.CreateCommand(
            """
            INSERT INTO toll.staged_transactions
              (txn_id, batch_id, seq, plaza_id, lane, occurred_at, vehicle_class, amount_cents,
               transponder_id, transponder_agency, plate_number, plate_state, plate_confidence, image_ref)
            SELECT * FROM unnest($1::text[], $2::text[], $3::int[], $4::text[], $5::int[], $6::timestamptz[], $7::int[], $8::bigint[],
                                 $9::text[], $10::text[], $11::text[], $12::text[], $13::double precision[], $14::text[])
            ON CONFLICT (txn_id) DO NOTHING
            """);
        cmd.Parameters.Add(new NpgsqlParameter { Value = rows.Select(r => r.TransactionId).ToArray() });
        cmd.Parameters.Add(new NpgsqlParameter { Value = rows.Select(r => r.BatchId).ToArray() });
        cmd.Parameters.Add(new NpgsqlParameter { Value = rows.Select(r => r.Seq).ToArray() });
        cmd.Parameters.Add(new NpgsqlParameter { Value = rows.Select(r => r.PlazaId).ToArray() });
        cmd.Parameters.Add(new NpgsqlParameter { Value = rows.Select(r => r.Lane).ToArray() });
        cmd.Parameters.Add(new NpgsqlParameter { Value = rows.Select(r => r.OccurredAt.ToUniversalTime()).ToArray(), NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz });
        cmd.Parameters.Add(new NpgsqlParameter { Value = rows.Select(r => r.VehicleClass).ToArray() });
        cmd.Parameters.Add(new NpgsqlParameter { Value = rows.Select(r => r.AmountCents).ToArray() });
        cmd.Parameters.Add(TextArray(rows.Select(r => r.TransponderId)));
        cmd.Parameters.Add(TextArray(rows.Select(r => r.TransponderAgency)));
        cmd.Parameters.Add(TextArray(rows.Select(r => r.PlateNumber)));
        cmd.Parameters.Add(TextArray(rows.Select(r => r.PlateState)));
        cmd.Parameters.Add(new NpgsqlParameter { Value = rows.Select(r => r.PlateConfidence).ToArray(), NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Double });
        cmd.Parameters.Add(TextArray(rows.Select(r => r.ImageRef)));
        return await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<IReadOnlyList<TollTransaction>> LoadPageAsync(string batchId, int afterSeq, int take, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand(
            """
            SELECT txn_id, batch_id, seq, plaza_id, lane, occurred_at, vehicle_class, amount_cents,
                   transponder_id, transponder_agency, plate_number, plate_state, plate_confidence, image_ref
            FROM toll.staged_transactions
            WHERE batch_id = $1 AND seq > $2
            ORDER BY seq
            LIMIT $3
            """);
        cmd.Parameters.Add(new NpgsqlParameter { Value = batchId });
        cmd.Parameters.Add(new NpgsqlParameter { Value = afterSeq });
        cmd.Parameters.Add(new NpgsqlParameter { Value = take });
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        var result = new List<TollTransaction>(take);
        while (await reader.ReadAsync(ct))
        {
            result.Add(new TollTransaction(
                TransactionId: reader.GetString(0),
                BatchId: reader.GetString(1),
                Seq: reader.GetInt32(2),
                PlazaId: reader.GetString(3),
                Lane: reader.GetInt32(4),
                OccurredAt: new DateTimeOffset(reader.GetDateTime(5), TimeSpan.Zero),
                VehicleClass: reader.GetInt32(6),
                AmountCents: reader.GetInt64(7),
                TransponderId: reader.IsDBNull(8) ? null : reader.GetString(8),
                TransponderAgency: reader.IsDBNull(9) ? null : reader.GetString(9),
                PlateNumber: reader.IsDBNull(10) ? null : reader.GetString(10),
                PlateState: reader.IsDBNull(11) ? null : reader.GetString(11),
                PlateConfidence: reader.IsDBNull(12) ? null : reader.GetDouble(12),
                ImageRef: reader.IsDBNull(13) ? null : reader.GetString(13)));
        }

        return result;
    }

    public async Task SetStatusAsync(string batchId, string status, int? dispatchedCount, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await conn.ExecuteAsync(new CommandDefinition(
            """
            UPDATE toll.batch_files
            SET status = @Status, dispatched_count = COALESCE(@DispatchedCount, dispatched_count), updated_at = now()
            WHERE batch_id = @BatchId
            """,
            new { BatchId = batchId, Status = status, DispatchedCount = dispatchedCount },
            cancellationToken: ct));
    }

    /// <summary>
    /// For a file that is no longer in incoming/: what earlier runs did with its content (matched by SHA-256, so a
    /// renamed copy counts). Read-only. file_events stores the sidecar's declared hash as sent, hence lower().
    /// </summary>
    public async Task<PriorHandling> FindPriorHandlingAsync(string contentSha256, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        var sha = contentSha256.ToLowerInvariant();
        var disposition = await conn.QueryFirstOrDefaultAsync<(string? FileName, string? Event, string? BatchId)>(new CommandDefinition(
            """
            SELECT file_name, event, batch_id
            FROM toll.file_events
            WHERE lower(content_sha256) = @Sha AND event IN ('ARCHIVED', 'QUARANTINED', 'DUPLICATE')
            ORDER BY id DESC
            LIMIT 1
            """,
            new { Sha = sha },
            cancellationToken: ct));
        var claim = await conn.QueryFirstOrDefaultAsync<(string? BatchId, string? Status, int TxnCount)>(new CommandDefinition(
            "SELECT batch_id, status, txn_count FROM toll.batch_files WHERE content_sha256 = @Sha",
            new { Sha = sha },
            cancellationToken: ct));

        return new PriorHandling(
            disposition.FileName is null ? null : new PriorDisposition(disposition.FileName, disposition.Event!, disposition.BatchId),
            claim.BatchId is null ? null : new PriorClaim(claim.BatchId, claim.Status!, claim.TxnCount));
    }

    public async Task RecordFileEventAsync(FileDispositionRequest e, string? workflowId, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await conn.ExecuteAsync(new CommandDefinition(
            """
            INSERT INTO toll.file_events (file_name, content_sha256, event, reason, batch_id, workflow_id)
            VALUES (@FileName, @ContentSha256, @Event, @Reason, @BatchId, @WorkflowId)
            ON CONFLICT (file_name, content_sha256, event) DO NOTHING
            """,
            new { e.FileName, e.ContentSha256, e.Event, e.Reason, e.BatchId, WorkflowId = workflowId },
            cancellationToken: ct));
    }

    private static NpgsqlParameter TextArray(IEnumerable<string?> values) =>
        new() { Value = values.ToArray(), NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text };
}
