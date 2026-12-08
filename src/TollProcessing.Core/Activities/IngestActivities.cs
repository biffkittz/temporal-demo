using Microsoft.Extensions.Logging;
using Temporalio.Activities;
using Temporalio.Exceptions;
using TollProcessing.Core.Clients;
using TollProcessing.Core.Data;
using TollProcessing.Core.Ingest;
using TollProcessing.Core.Models;

namespace TollProcessing.Core.Activities;

/// <summary>
/// The file side of the pipeline. Registered by the <c>ingest</c> worker role and run on
/// <see cref="TaskQueues.Ingest"/> (toll-ingest): memory/IO-heavy work, deliberately low concurrency per worker.
///
/// About activities in general: they are ordinary .NET methods, so unlike workflow code they may do I/O, read the
/// clock and call other systems. Temporal runs each one AT LEAST once (a worker can finish the work and die before
/// reporting it), so every activity here is safe to repeat; the comments say how. Timeouts and retry policies are set
/// by the calling workflow (<see cref="Workflows.ActivityProfiles"/>), not here.
/// </summary>
public class IngestActivities(FileServiceClient files, BatchRepository batches, ILogger<IngestActivities> logger)
{
    private const int StageChunkSize = 500;

    /// <summary>
    /// Called by FtpPollerWorkflow on every poll. Lists files in incoming/ whose .sha256 sidecar exists (the sender
    /// writes it last, so it means "upload complete"), up to <c>MaxFiles</c>. Read-only, so a retry is harmless.
    /// </summary>
    [Activity("Ingest.ListReadyFiles")]
    public Task<IReadOnlyList<ReadyFile>> ListReadyFilesAsync(ListReadyFilesRequest request) =>
        files.ListReadyAsync(FileFolders.Incoming, request.MaxFiles, ActivityExecutionContext.Current.CancellationToken);

    /// <summary>
    /// Called once by BatchFileWorkflow. Download → verify SHA-256 → XSD + semantic validation → claim (dedup) →
    /// stage rows in Postgres. Corrupt/invalid content fails NON-retryably (retrying can't fix bytes); transient IO
    /// fails retryably. Long-running, so it heartbeats its progress and resumes from the last heartbeat on retry.
    /// Returns only a summary (batch ID, counts, totals): the rows stay in Postgres, out of workflow history.
    /// A file that is no longer in incoming/ returns AlreadyHandled or Missing instead of retrying forever.
    /// </summary>
    [Activity("Ingest.StageBatchFile")]
    public async Task<StageBatchResult> StageBatchFileAsync(StageBatchRequest request)
    {
        var ctx = ActivityExecutionContext.Current;
        var ct = ctx.CancellationToken;

        // Rows staged by an earlier attempt: the last heartbeat it recorded (0 on the first attempt). Step 5 resumes here.
        var start = ctx.Info.HeartbeatDetails.Count > 0 ? await ctx.Info.HeartbeatDetailAtAsync<int>(0) : 0;

        // 1. Download the file, heartbeating as the bytes arrive. The 30-second heartbeat timeout is how Temporal
        //    notices a dead ingest worker long before the 10-minute StartToClose would. It counts from the start of
        //    the attempt, so without heartbeats DURING the download any file taking over ~30 s to arrive (an
        //    end-of-day file over a slow link) would time out on every attempt. With them, a download that keeps
        //    moving can take the whole 10 minutes, and one that stalls fails within ~30 s of its last bytes.
        //    Heartbeat the saved progress, NOT 0: the latest heartbeat is what the next attempt resumes from, so a 0
        //    would throw away an earlier attempt's progress if this attempt also fails before staging its first chunk.
        //    null = the file is no longer in incoming/ (HTTP 404). No retry can bring it back, so find out why.
        var content = await files.DownloadAsync(FileFolders.Incoming, request.FileName, _ => ctx.Heartbeat(start), ct);
        if (content is null)
        {
            return await FileGoneAsync(request, ctx.Info.WorkflowId, ct);
        }

        // 2. Integrity: recompute the SHA-256 and compare it with the sidecar's. A mismatch means corrupt or
        //    truncated bytes. No retry can fix that, so fail with a NON-retryable error → the workflow quarantines the file.
        var actualSha = BatchFileParser.Sha256Hex(content);
        if (!string.Equals(actualSha, request.DeclaredSha256, StringComparison.OrdinalIgnoreCase))
        {
            throw new ApplicationFailureException(
                $"Checksum mismatch for {request.FileName}: sidecar says {request.DeclaredSha256[..12]}…, content is {actualSha[..12]}… ({content.Length} bytes). File is corrupt or truncated.",
                ErrorTypes.CorruptBatchFile,
                nonRetryable: true);
        }

        // 3. Structure and content: XSD (root namespace included), trailer count and total, seq continuity, unique
        //    IDs. Any problem → non-retryable InvalidBatchFile → quarantine.
        ParsedBatch batch;
        try
        {
            batch = BatchFileParser.Parse(content);
        }
        catch (BatchValidationException ex)
        {
            throw new ApplicationFailureException($"{request.FileName}: {ex.Message}", ErrorTypes.InvalidBatchFile, nonRetryable: true);
        }

        // Parsing a large file takes seconds (200,000 rows ≈ 5 s). Heartbeat again so the claim and the first chunk
        // below get a full heartbeat timeout of their own.
        ctx.Heartbeat(start);

        // 4. Claim the file in Postgres (toll.batch_files: content_sha256 UNIQUE, batch_id primary key).
        //    Claimed   = content never seen before: carry on.
        //    Resumed   = content claimed earlier but still STAGED (an earlier attempt died part-way): carry on.
        //    Duplicate = content already dispatched/archived (a renamed re-drop, or a re-drop after Temporal's
        //                retention) → the workflow moves it to duplicates/.
        //    Conflict  = same batch ID but DIFFERENT content → non-retryable, needs a human.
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

        // 5. Stage the rows: bulk-insert 500 at a time (one SQL statement per chunk, ON CONFLICT DO NOTHING), and
        //    heartbeat the number of rows done after each chunk.
        // Resume from the last heartbeat if a previous attempt died part-way (inserts are idempotent anyway).
        for (var i = start; i < batch.Transactions.Count; i += StageChunkSize)
        {
            var chunk = batch.Transactions.Skip(i).Take(StageChunkSize).ToList();
            await batches.InsertStagedAsync(chunk, ct);
            ctx.Heartbeat(i + chunk.Count);
        }

        // Logged once per ATTEMPT (activities are not replayed, but a retried attempt logs again).
        logger.LogInformation("Staged batch {BatchId} from {File}: {Count} txns ({Claim})", batch.BatchId, request.FileName, batch.Transactions.Count, claim.Outcome);
        return new StageBatchResult(StageOutcome.Staged, batch.BatchId, batch.PlazaId, batch.Transactions.Count, batch.TotalAmountCents, null);
    }

    /// <summary>
    /// The file is no longer in incoming/. Postgres (matched on content, so a renamed copy counts) tells two very
    /// different cases apart:
    /// <list type="bullet">
    /// <item>AlreadyHandled: an earlier run archived, quarantined or de-duplicated this content. Typically a poll listed
    ///       the file just before that run moved it, then started this run after that run had closed. Benign.</item>
    /// <item>Missing: no run ever finished with this content, so the file vanished unprocessed (deleted or moved by
    ///       hand?) and tolls may be lost. Recorded as a MISSING audit event and logged as an error.</item>
    /// </list>
    /// Both are idempotent: the lookup is read-only and the audit insert ignores a repeat.
    /// </summary>
    private async Task<StageBatchResult> FileGoneAsync(StageBatchRequest request, string? workflowId, CancellationToken ct)
    {
        var prior = await batches.FindPriorHandlingAsync(request.DeclaredSha256, ct);
        if (prior.Disposition is { } done)
        {
            var detail = $"{request.FileName} is no longer in incoming/: this content was already {done.Event} as {done.FileName}";
            logger.LogInformation("Batch file already handled: {Detail}", detail);
            return new StageBatchResult(StageOutcome.AlreadyHandled, done.BatchId ?? prior.Claim?.BatchId, null, 0, 0, null, detail);
        }

        var reason = prior.Claim is { } claim
            ? $"{request.FileName} vanished from incoming/ before processing finished: batch {claim.BatchId} ({claim.TxnCount} transactions) is {claim.Status} and no run archived it"
            : $"{request.FileName} vanished from incoming/ before any run processed it: nothing was staged from it";
        await batches.RecordFileEventAsync(
            new FileDispositionRequest(request.FileName, request.DeclaredSha256, FileFolders.Incoming, "MISSING", reason, prior.Claim?.BatchId),
            workflowId,
            ct);
        logger.LogError("Batch file missing: {Reason}", reason);
        return new StageBatchResult(StageOutcome.Missing, prior.Claim?.BatchId, null, prior.Claim?.TxnCount ?? 0, 0, null, reason);
    }

    /// <summary>
    /// Called by BatchFileWorkflow at the end: archive/ after dispatch, quarantine/ for a bad file, duplicates/ for a
    /// repeat. Move the file to archive/quarantine/duplicates and write the audit event. Both steps are idempotent: the
    /// move succeeds if the file is already there, and the audit insert ignores a repeat (ON CONFLICT DO NOTHING).
    /// If the file is in neither folder (removed by hand mid-batch), no retry can fix that: the decision is still
    /// recorded, noting that nothing was moved.
    /// </summary>
    [Activity("Ingest.DispositionFile")]
    public async Task DispositionFileAsync(FileDispositionRequest request)
    {
        var ctx = ActivityExecutionContext.Current;
        var moved = await files.MoveAsync(request.FileName, FileFolders.Incoming, request.ToFolder, ctx.CancellationToken);
        var recorded = moved ? request : request with { Reason = $"{request.Reason} (file was no longer in incoming/; nothing moved)" };
        await batches.RecordFileEventAsync(recorded, ctx.Info.WorkflowId, ctx.CancellationToken);
        if (moved)
        {
            logger.LogInformation("File {File} → {Folder} ({Event}): {Reason}", request.FileName, request.ToFolder, request.Event, request.Reason);
        }
        else
        {
            logger.LogWarning("File {File} was not in incoming/ or {Folder}; recorded {Event} without moving it", request.FileName, request.ToFolder, request.Event);
        }
    }
}
