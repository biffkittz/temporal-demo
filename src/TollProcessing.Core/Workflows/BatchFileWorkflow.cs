using Microsoft.Extensions.Logging;
using Temporalio.Api.Enums.V1;
using ParentClosePolicy = Temporalio.Workflows.ParentClosePolicy;
using Temporalio.Common;
using Temporalio.Exceptions;
using Temporalio.Workflows;
using TollProcessing.Core.Activities;
using TollProcessing.Core.Models;

namespace TollProcessing.Core.Workflows;

/// <summary>
/// STEP 2 of the pipeline: one workflow per batch file. Validate + stage, then "dispatch &amp; detach" one
/// <see cref="TollTransactionWorkflow"/> per transaction: start it, and don't wait for it to finish.
///
/// Flow (activity names in brackets):
/// <list type="number">
/// <item>[Ingest.StageBatchFile] downloads, verifies and parses the file, de-duplicates it, and writes every
///       transaction to Postgres. A bad file goes to quarantine/ and a repeat to duplicates/ ([Ingest.DispositionFile]).
///       A file already gone from incoming/ ends the run: AlreadyHandled (an earlier run moved it) or Missing
///       (it vanished unprocessed; alert).</item>
/// <item>Dispatch loop: [Batch.LoadStagedPage] reads the next page of staged transactions, and a child workflow is
///       started for each one. Continue-as-new every MaxChildrenPerRun starts.</item>
/// <item>Finish: [Batch.MarkStatus] DISPATCHED → [Ingest.DispositionFile] to archive/ → [Batch.MarkStatus] ARCHIVED.</item>
/// </list>
///
/// Fan-out rules (respecting Temporal limits):
/// <list type="bullet">
/// <item>Children are started in pages (one activity loads a page from Postgres; the file never enters history).</item>
/// <item>We await only the child START, with ParentClosePolicy.Abandon. An IOP outage or a 48h plate review
///       therefore never stalls the batch, and a slow transaction never blocks a fast one.</item>
/// <item>After MaxChildrenPerRun starts (default 1,000 &lt; the 2,000 pending-child limit), or when the server
///       suggests it, we continue-as-new with a checkpoint. History stays small regardless of file size.</item>
/// <item>Child IDs are txn-{transactionId} with RejectDuplicate, so re-dispatch after a retry/reset is a no-op.</item>
/// </list>
/// Downstream protection is NOT done here: it lives in the activity task queues (rate limits + worker slots),
/// which buffer any burst durably inside Temporal.
/// </summary>
[Workflow]
public class BatchFileWorkflow
{
    /// <summary>
    /// What the GetProgress query returns: stage, batch ID, transaction count, dispatch cursor and run number.
    /// Lets an operator watch a big file being dispatched.
    /// </summary>
    private BatchProgress progress = new(string.Empty, BatchStatuses.Staging, null, 0, 0, 1);

    /// <summary>Query: read-only, answered from the workflow's memory; it never changes state or adds history.</summary>
    [WorkflowQuery]
    public BatchProgress GetProgress() => progress;

    [WorkflowRun]
    public async Task<BatchFileResult> RunAsync(BatchFileInput input)
    {
        // A run started by continue-as-new arrives with a checkpoint (batch ID, cursor, counts). The first run has none.
        var checkpoint = input.Checkpoint;
        progress = new(input.FileName, BatchStatuses.Staging, checkpoint?.BatchId, checkpoint?.TxnCount ?? 0, checkpoint?.Cursor ?? 0, checkpoint?.RunNumber ?? 1);

        // ── First run only: validate and stage the file ──────────────────────────────────────────────────────
        if (checkpoint is null)
        {
            SetStage(BatchStatuses.Staging);
            StageBatchResult staged;
            try
            {
                // ── Activity: Ingest.StageBatchFile (task queue toll-ingest) ───────────────────────────────
                // Downloads the file, checks its SHA-256 against the sidecar, validates it (XSD, trailer count and
                // total), claims it in Postgres (de-duplication), then bulk-inserts every transaction into
                // toll.staged_transactions. Only a small summary (batch ID, counts, totals) comes back, so the file
                // itself never enters workflow history (the claim-check pattern).
                // Heartbeats while the file downloads and after every 500 rows staged: a dead ingest worker is
                // noticed within 30 s, and the retry resumes from the last heartbeat. We wait here until it completes.
                staged = await Workflow.ExecuteActivityAsync(
                    (IngestActivities a) => a.StageBatchFileAsync(new StageBatchRequest(input.FileName, input.DeclaredSha256)),
                    ActivityProfiles.Staging(input.FileName));
            }
            catch (ActivityFailureException ex) when (ex.InnerException is ApplicationFailureException
            {
                ErrorType: ErrorTypes.CorruptBatchFile or ErrorTypes.InvalidBatchFile or ErrorTypes.BatchIdConflict,
            } failure)
            {
                // A bad file can never succeed on retry, so the activity failed with a NON-retryable error of one of
                // these types. Quarantine it (move it to quarantine/ and write an audit event) and end with status
                // Quarantined: a business outcome, not a failed workflow.
                await DispositionAsync(input, FileFolders.Quarantine, "QUARANTINED", $"{failure.ErrorType}: {failure.Message}", null);
                SetStage(BatchStatuses.Quarantined);
                return new BatchFileResult(input.FileName, BatchStatuses.Quarantined, null, 0, 0, 0, 1, failure.Message);
            }

            // Search attribute: lets operators find this workflow by BatchId in the UI or `temporal workflow list`.
            // (BatchId is null only when the file was already gone, so staging could never read it.)
            if (staged.BatchId is not null)
            {
                Workflow.UpsertTypedSearchAttributes(TollSearchAttributes.BatchId.ValueSet(staged.BatchId));
            }

            if (staged.Outcome == StageOutcome.Duplicate)
            {
                // This content was already processed (a renamed copy, or a re-drop after Temporal's retention; the
                // Postgres claim caught it): move this copy to duplicates/ and stop. Nothing is dispatched twice.
                await DispositionAsync(input, FileFolders.Duplicates, "DUPLICATE", $"Identical content already processed as {staged.DuplicateOfFile}", staged.BatchId);
                SetStage(BatchStatuses.Duplicate);
                return new BatchFileResult(input.FileName, BatchStatuses.Duplicate, staged.BatchId, staged.TxnCount, 0, 0, 1, $"Duplicate of {staged.DuplicateOfFile}");
            }

            // The two outcomes below mean the file was no longer in incoming/. Never call DispositionFile for them:
            // there is nothing left to move.
            if (staged.Outcome == StageOutcome.AlreadyHandled)
            {
                // Benign race: a poll listed this file just before an earlier run moved it, and started this run
                // (AllowDuplicate) once that run had closed. That run already archived, quarantined or de-duplicated
                // the content, so there is nothing to do.
                Workflow.Logger.LogInformation("Batch file {File} already handled: {Detail}", input.FileName, staged.Detail);
                SetStage(BatchStatuses.AlreadyHandled);
                return new BatchFileResult(input.FileName, BatchStatuses.AlreadyHandled, staged.BatchId, 0, 0, 0, 1, staged.Detail);
            }

            if (staged.Outcome == StageOutcome.Missing)
            {
                // The file vanished before any run finished with it (deleted or moved by hand?): its tolls may never
                // have been billed. The activity wrote a MISSING audit event. End with a status operators alert on
                // (TollStatus = 'Missing'), not a failed workflow: a person has to find the file and re-drop it.
                Workflow.Logger.LogError("Batch file {File} is missing: {Detail}", input.FileName, staged.Detail);
                SetStage(BatchStatuses.Missing);
                return new BatchFileResult(input.FileName, BatchStatuses.Missing, staged.BatchId, staged.TxnCount, 0, 0, 1, staged.Detail);
            }

            // Everything is staged. From here on, all the state the dispatch loop needs is in this checkpoint, which
            // continue-as-new carries into the next run.
            checkpoint = new BatchCheckpoint(staged.BatchId!, staged.PlazaId!, staged.TxnCount, staged.TotalAmountCents, Cursor: 0, Dispatched: 0, AlreadyDispatched: 0, RunNumber: 1);
        }

        progress = progress with { BatchId = checkpoint.BatchId, TxnCount = checkpoint.TxnCount };
        SetStage(BatchStatuses.Dispatching);

        // ── Dispatch: start one TollTransactionWorkflow per staged transaction, a page at a time ─────────────
        var startedThisRun = 0;
        while (checkpoint.Cursor < checkpoint.TxnCount)
        {
            // Continue-as-new if we hit the max children per run, or if we started at least one and the server
            // suggests it (to keep history small). This ends the current run and starts a fresh one with the SAME
            // workflow ID and an empty history, passing the checkpoint as input. The cursor survives; the history doesn't.
            if (startedThisRun >= input.Policy.MaxChildrenPerRun || (startedThisRun > 0 && Workflow.ContinueAsNewSuggested))
            {
                Workflow.Logger.LogInformation(
                    "Batch {BatchId}: {Started} children started this run (cursor {Cursor}/{Total}); continuing as new",
                    checkpoint.BatchId, startedThisRun, checkpoint.Cursor, checkpoint.TxnCount);
                var next = input with { Checkpoint = checkpoint with { RunNumber = checkpoint.RunNumber + 1 } };
                throw Workflow.CreateContinueAsNewException((BatchFileWorkflow wf) => wf.RunAsync(next));
            }

            // Page size: up to DispatchPageSize (500), but never past this run's MaxChildrenPerRun budget.
            var take = Math.Min(input.Policy.DispatchPageSize, input.Policy.MaxChildrenPerRun - startedThisRun);

            // ── Activity: Batch.LoadStagedPage (task queue toll-core) ──────────────────────────────────────────
            // Reads the next page from Postgres: WHERE seq > cursor ORDER BY seq LIMIT take. The page is an activity
            // RESULT, so it is recorded in history: that's why pages are bounded (at most 500 rows).
            var page = await Workflow.ExecuteActivityAsync(
                (BatchActivities a) => a.LoadStagedPageAsync(new LoadPageRequest(checkpoint.BatchId, checkpoint.Cursor, take)),
                ActivityProfiles.Bookkeeping($"Load txns after seq {checkpoint.Cursor}"));
            if (page.Count == 0)
            {
                break; // defensive: staged rows are immutable, so this only happens if seq numbering is short
            }

            // Start a child toll transaction workflow for each transaction in the page. We await only the STARTS
            // (all issued together), not the transactions' completion: we only care that they started successfully.
            var starts = page.Select(t => DispatchAsync(t, input.Policy)).ToList();

            await Workflow.WhenAllAsync(starts);

            // DispatchAsync returns false when the child already existed (this page was dispatched before a retry or
            // reset). Those are counted separately and never started twice.
            var newlyStarted = starts.Count(s => s.Result);

            // Advance the cursor to the last seq in this page (page[^1] = the last element).
            checkpoint = checkpoint with
            {
                Cursor = page[^1].Seq,
                Dispatched = checkpoint.Dispatched + newlyStarted,
                AlreadyDispatched = checkpoint.AlreadyDispatched + (page.Count - newlyStarted),
            };
            startedThisRun += page.Count;
            progress = progress with { Cursor = checkpoint.Cursor };
        }

        // ── Finish: record the outcome in Postgres and archive the file ───────────────────────────────────────
        // "Dispatched" means every transaction has been handed to its own workflow, not that they have settled;
        // settlement is tracked per transaction (reconciliation view).
        var total = checkpoint.Dispatched + checkpoint.AlreadyDispatched;

        // Activity: Batch.MarkStatus (toll-core) → toll.batch_files.status = DISPATCHED, with the dispatched count.
        await Workflow.ExecuteActivityAsync(
            (BatchActivities a) => a.MarkBatchStatusAsync(new BatchStatusUpdate(checkpoint.BatchId, "DISPATCHED", total)),
            ActivityProfiles.Bookkeeping("Mark batch dispatched"));

        // Activity: Ingest.DispositionFile (toll-ingest) → move the file to archive/ and write an ARCHIVED audit event.
        await DispositionAsync(input, FileFolders.Archive, "ARCHIVED", $"All {checkpoint.TxnCount} transactions durably dispatched", checkpoint.BatchId);

        // Activity: Batch.MarkStatus (toll-core) → status ARCHIVED. Each of these three steps is idempotent.
        await Workflow.ExecuteActivityAsync(
            (BatchActivities a) => a.MarkBatchStatusAsync(new BatchStatusUpdate(checkpoint.BatchId, "ARCHIVED", total)),
            ActivityProfiles.Bookkeeping("Mark batch archived"));

        SetStage(BatchStatuses.Dispatched);
        return new BatchFileResult(input.FileName, BatchStatuses.Dispatched, checkpoint.BatchId, checkpoint.TxnCount, checkpoint.Dispatched, checkpoint.AlreadyDispatched, checkpoint.RunNumber, null);
    }

    /// <summary>
    /// Starts the child workflow for one transaction and returns once Temporal has recorded the start (not when the
    /// transaction finishes). Returns true if newly started, false if a workflow for this transaction already exists.
    /// </summary>
    private static async Task<bool> DispatchAsync(TollTransaction txn, ProcessingPolicy policy)
    {
        // Pure code, no activity: local tag, another agency's tag, or plate only. Used for the summary and search attributes.
        var kind = TxnClassifier.Classify(txn);
        try
        {
            await Workflow.StartChildWorkflowAsync(
                (TollTransactionWorkflow wf) => wf.RunAsync(new TollTransactionInput(txn, policy)),
                new ChildWorkflowOptions
                {
                    // txn-{transactionId}: the business key. With RejectDuplicate, Temporal refuses a second workflow
                    // for the same transaction (open or closed within retention); the ledger's primary key backs that up.
                    Id = WorkflowIds.Transaction(txn.TransactionId),
                    TaskQueue = TaskQueues.Orchestration,

                    // The transaction keeps running when this batch run continues-as-new or completes.
                    ParentClosePolicy = ParentClosePolicy.Abandon,
                    IdReusePolicy = WorkflowIdReusePolicy.RejectDuplicate,

                    // Shown in the UI list. No plate, tag number or name here: a codec would encrypt summaries, but we keep them PII-free anyway.
                    StaticSummary = $"{kind} ${txn.AmountCents / 100m:0.00} at {txn.PlazaId} lane {txn.Lane}",

                    // Set at start, so operators can filter by batch, kind and status from the first second.
                    TypedSearchAttributes = new SearchAttributeCollection.Builder()
                        .Set(TollSearchAttributes.BatchId, txn.BatchId)
                        .Set(TollSearchAttributes.TxnKind, kind.ToString())
                        .Set(TollSearchAttributes.TollStatus, TxnStatuses.Received)
                        .ToSearchAttributeCollection(),
                });
            return true;
        }
        catch (WorkflowAlreadyStartedException)
        {
            // Already dispatched (a retry, reset or re-run of this page): expected, not an error.
            return false;
        }
    }

    /// <summary>
    /// Activity Ingest.DispositionFile (toll-ingest): move the file from incoming/ to archive/, quarantine/ or
    /// duplicates/ and write the audit event. Both steps are idempotent, so a retry is harmless.
    /// </summary>
    private static Task DispositionAsync(BatchFileInput input, string folder, string evt, string reason, string? batchId) =>
        Workflow.ExecuteActivityAsync(
            (IngestActivities a) => a.DispositionFileAsync(new FileDispositionRequest(input.FileName, input.DeclaredSha256, folder, evt, reason, batchId)),
            ActivityProfiles.FileDisposition($"Move {input.FileName} → {folder}"));

    /// <summary>Updates the query state and the TollStatus search attribute, so the stage shows in the UI and in list filters.</summary>
    private void SetStage(string stage)
    {
        progress = progress with { Stage = stage };
        Workflow.UpsertTypedSearchAttributes(TollSearchAttributes.TollStatus.ValueSet(stage));
    }
}
