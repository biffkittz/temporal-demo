using Microsoft.Extensions.Logging;
using Temporalio.Activities;
using Temporalio.Exceptions;
using TollProcessing.Core.Clients;
using TollProcessing.Core.Data;
using TollProcessing.Core.Ingest;
using TollProcessing.Core.Models;

namespace TollProcessing.Core.Activities;

/// <summary>
/// Runs on <see cref="TaskQueues.Ingest"/>: memory/IO-heavy work, deliberately low concurrency per worker.
/// </summary>
public class IngestActivities(FileServiceClient files, BatchRepository batches, ILogger<IngestActivities> logger)
{
    private const int StageChunkSize = 500;

    [Activity("Ingest.ListReadyFiles")]
    public Task<IReadOnlyList<ReadyFile>> ListReadyFilesAsync(ListReadyFilesRequest request) =>
        files.ListReadyAsync(FileFolders.Incoming, request.MaxFiles, ActivityExecutionContext.Current.CancellationToken);

    /// <summary>
    /// Download → verify SHA-256 → XSD + semantic validation → claim (dedup) → stage rows in Postgres.
    /// Corrupt/invalid content fails NON-retryably (retrying can't fix bytes); transient IO fails retryably.
    /// Long-running, so it heartbeats its progress and resumes from the last heartbeat on retry.
    /// </summary>
    [Activity("Ingest.StageBatchFile")]
    public async Task<StageBatchResult> StageBatchFileAsync(StageBatchRequest request)
    {
        var ctx = ActivityExecutionContext.Current;
        var ct = ctx.CancellationToken;

        var content = await files.DownloadAsync(FileFolders.Incoming, request.FileName, ct);
        ctx.Heartbeat(0);

        var actualSha = BatchFileParser.Sha256Hex(content);
        if (!string.Equals(actualSha, request.DeclaredSha256, StringComparison.OrdinalIgnoreCase))
        {
            throw new ApplicationFailureException(
                $"Checksum mismatch for {request.FileName}: sidecar says {request.DeclaredSha256[..12]}…, content is {actualSha[..12]}… ({content.Length} bytes). File is corrupt or truncated.",
                ErrorTypes.CorruptBatchFile,
                nonRetryable: true);
        }

        ParsedBatch batch;
        try
        {
            batch = BatchFileParser.Parse(content);
        }
        catch (BatchValidationException ex)
        {
            throw new ApplicationFailureException($"{request.FileName}: {ex.Message}", ErrorTypes.InvalidBatchFile, nonRetryable: true);
        }

        var claim = await batches.ClaimAsync(batch, actualSha, request.FileName, ctx.Info.WorkflowId ?? "n/a", ct);
        switch (claim.Outcome)
        {
            case ClaimOutcome.Duplicate:
                logger.LogWarning("Duplicate batch file {File}: content already processed as {Original}", request.FileName, claim.ExistingFileName);
                return new StageBatchResult(StageOutcome.Duplicate, batch.BatchId, batch.PlazaId, batch.Transactions.Count, batch.TotalAmountCents, claim.ExistingFileName);
            case ClaimOutcome.Conflict:
                throw new ApplicationFailureException(
                    $"Batch id {batch.BatchId} was already received with DIFFERENT content (file {claim.ExistingFileName}). Manual review required.",
                    ErrorTypes.BatchIdConflict,
                    nonRetryable: true);
        }

        // Resume from the last heartbeat if a previous attempt died part-way (inserts are idempotent anyway).
        var start = ctx.Info.HeartbeatDetails.Count > 0 ? await ctx.Info.HeartbeatDetailAtAsync<int>(0) : 0;
        for (var i = start; i < batch.Transactions.Count; i += StageChunkSize)
        {
            var chunk = batch.Transactions.Skip(i).Take(StageChunkSize).ToList();
            await batches.InsertStagedAsync(chunk, ct);
            ctx.Heartbeat(i + chunk.Count);
        }

        logger.LogInformation("Staged batch {BatchId} from {File}: {Count} txns ({Claim})", batch.BatchId, request.FileName, batch.Transactions.Count, claim.Outcome);
        return new StageBatchResult(StageOutcome.Staged, batch.BatchId, batch.PlazaId, batch.Transactions.Count, batch.TotalAmountCents, null);
    }

    /// <summary>Move the file to archive/quarantine/duplicates and write the audit event. Both steps are idempotent.</summary>
    [Activity("Ingest.DispositionFile")]
    public async Task DispositionFileAsync(FileDispositionRequest request)
    {
        var ctx = ActivityExecutionContext.Current;
        await files.MoveAsync(request.FileName, FileFolders.Incoming, request.ToFolder, ctx.CancellationToken);
        await batches.RecordFileEventAsync(request, ctx.Info.WorkflowId, ctx.CancellationToken);
        logger.LogInformation("File {File} → {Folder} ({Event}): {Reason}", request.FileName, request.ToFolder, request.Event, request.Reason);
    }
}
