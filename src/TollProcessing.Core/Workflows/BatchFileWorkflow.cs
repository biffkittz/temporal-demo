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
/// One workflow per batch file: validate + stage, then "dispatch &amp; detach" one
/// <see cref="TollTransactionWorkflow"/> per transaction.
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
    private BatchProgress progress = new(string.Empty, BatchStatuses.Staging, null, 0, 0, 1);

    [WorkflowQuery]
    public BatchProgress GetProgress() => progress;

    [WorkflowRun]
    public async Task<BatchFileResult> RunAsync(BatchFileInput input)
    {
        var checkpoint = input.Checkpoint;
        progress = new(input.FileName, BatchStatuses.Staging, checkpoint?.BatchId, checkpoint?.TxnCount ?? 0, checkpoint?.Cursor ?? 0, checkpoint?.RunNumber ?? 1);

        // first run
        if (checkpoint is null)
        {
            SetStage(BatchStatuses.Staging);
            StageBatchResult staged;
            try
            {
                // wait for StageBatchFile activity to complete
                staged = await Workflow.ExecuteActivityAsync(
                    (IngestActivities a) => a.StageBatchFileAsync(new StageBatchRequest(input.FileName, input.DeclaredSha256)),
                    ActivityProfiles.Staging(input.FileName));
            }
            catch (ActivityFailureException ex) when (ex.InnerException is ApplicationFailureException
            {
                ErrorType: ErrorTypes.CorruptBatchFile or ErrorTypes.InvalidBatchFile or ErrorTypes.BatchIdConflict,
            } failure)
            {
                await DispositionAsync(input, FileFolders.Quarantine, "QUARANTINED", $"{failure.ErrorType}: {failure.Message}", null);
                SetStage(BatchStatuses.Quarantined);
                return new BatchFileResult(input.FileName, BatchStatuses.Quarantined, null, 0, 0, 0, 1, failure.Message);
            }

            Workflow.UpsertTypedSearchAttributes(TollSearchAttributes.BatchId.ValueSet(staged.BatchId));
            if (staged.Outcome == StageOutcome.Duplicate)
            {
                await DispositionAsync(input, FileFolders.Duplicates, "DUPLICATE", $"Identical content already processed as {staged.DuplicateOfFile}", staged.BatchId);
                SetStage(BatchStatuses.Duplicate);
                return new BatchFileResult(input.FileName, BatchStatuses.Duplicate, staged.BatchId, staged.TxnCount, 0, 0, 1, $"Duplicate of {staged.DuplicateOfFile}");
            }

            checkpoint = new BatchCheckpoint(staged.BatchId, staged.PlazaId, staged.TxnCount, staged.TotalAmountCents, Cursor: 0, Dispatched: 0, AlreadyDispatched: 0, RunNumber: 1);
        }

        progress = progress with { BatchId = checkpoint.BatchId, TxnCount = checkpoint.TxnCount };
        SetStage(BatchStatuses.Dispatching);

        var startedThisRun = 0;
        while (checkpoint.Cursor < checkpoint.TxnCount)
        {
            if (startedThisRun >= input.Policy.MaxChildrenPerRun || (startedThisRun > 0 && Workflow.ContinueAsNewSuggested))
            {
                Workflow.Logger.LogInformation(
                    "Batch {BatchId}: {Started} children started this run (cursor {Cursor}/{Total}); continuing as new",
                    checkpoint.BatchId, startedThisRun, checkpoint.Cursor, checkpoint.TxnCount);
                var next = input with { Checkpoint = checkpoint with { RunNumber = checkpoint.RunNumber + 1 } };
                throw Workflow.CreateContinueAsNewException((BatchFileWorkflow wf) => wf.RunAsync(next));
            }

            var take = Math.Min(input.Policy.DispatchPageSize, input.Policy.MaxChildrenPerRun - startedThisRun);
            var page = await Workflow.ExecuteActivityAsync(
                (BatchActivities a) => a.LoadStagedPageAsync(new LoadPageRequest(checkpoint.BatchId, checkpoint.Cursor, take)),
                ActivityProfiles.Bookkeeping($"Load txns after seq {checkpoint.Cursor}"));
            if (page.Count == 0)
            {
                break; // defensive: staged rows are immutable, so this only happens if seq numbering is short
            }

            var starts = page.Select(t => DispatchAsync(t, input.Policy)).ToList();
            await Workflow.WhenAllAsync(starts);
            var newlyStarted = starts.Count(s => s.Result);

            checkpoint = checkpoint with
            {
                Cursor = page[^1].Seq,
                Dispatched = checkpoint.Dispatched + newlyStarted,
                AlreadyDispatched = checkpoint.AlreadyDispatched + (page.Count - newlyStarted),
            };
            startedThisRun += page.Count;
            progress = progress with { Cursor = checkpoint.Cursor };
        }

        var total = checkpoint.Dispatched + checkpoint.AlreadyDispatched;
        await Workflow.ExecuteActivityAsync(
            (BatchActivities a) => a.MarkBatchStatusAsync(new BatchStatusUpdate(checkpoint.BatchId, "DISPATCHED", total)),
            ActivityProfiles.Bookkeeping("Mark batch dispatched"));
        await DispositionAsync(input, FileFolders.Archive, "ARCHIVED", $"All {checkpoint.TxnCount} transactions durably dispatched", checkpoint.BatchId);
        await Workflow.ExecuteActivityAsync(
            (BatchActivities a) => a.MarkBatchStatusAsync(new BatchStatusUpdate(checkpoint.BatchId, "ARCHIVED", total)),
            ActivityProfiles.Bookkeeping("Mark batch archived"));

        SetStage(BatchStatuses.Dispatched);
        return new BatchFileResult(input.FileName, BatchStatuses.Dispatched, checkpoint.BatchId, checkpoint.TxnCount, checkpoint.Dispatched, checkpoint.AlreadyDispatched, checkpoint.RunNumber, null);
    }

    /// <summary>Returns true if newly started, false if a workflow for this transaction already exists.</summary>
    private static async Task<bool> DispatchAsync(TollTransaction txn, ProcessingPolicy policy)
    {
        var kind = TxnClassifier.Classify(txn);
        try
        {
            await Workflow.StartChildWorkflowAsync(
                (TollTransactionWorkflow wf) => wf.RunAsync(new TollTransactionInput(txn, policy)),
                new ChildWorkflowOptions
                {
                    Id = WorkflowIds.Transaction(txn.TransactionId),
                    TaskQueue = TaskQueues.Orchestration,
                    ParentClosePolicy = ParentClosePolicy.Abandon,
                    IdReusePolicy = WorkflowIdReusePolicy.RejectDuplicate,
                    StaticSummary = $"{kind} ${txn.AmountCents / 100m:0.00} at {txn.PlazaId} lane {txn.Lane}",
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
            return false;
        }
    }

    private static Task DispositionAsync(BatchFileInput input, string folder, string evt, string reason, string? batchId) =>
        Workflow.ExecuteActivityAsync(
            (IngestActivities a) => a.DispositionFileAsync(new FileDispositionRequest(input.FileName, input.DeclaredSha256, folder, evt, reason, batchId)),
            ActivityProfiles.FileDisposition($"Move {input.FileName} → {folder}"));

    private void SetStage(string stage)
    {
        progress = progress with { Stage = stage };
        Workflow.UpsertTypedSearchAttributes(TollSearchAttributes.TollStatus.ValueSet(stage));
    }
}
