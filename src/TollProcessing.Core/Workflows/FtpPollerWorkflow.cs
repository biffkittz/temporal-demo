using Microsoft.Extensions.Logging;
using Temporalio.Api.Enums.V1;
using ParentClosePolicy = Temporalio.Workflows.ParentClosePolicy;
using Temporalio.Exceptions;
using Temporalio.Workflows;
using TollProcessing.Core.Activities;
using TollProcessing.Core.Models;

namespace TollProcessing.Core.Workflows;

/// <summary>
/// STEP 1 of the pipeline: find newly uploaded batch files and hand each one to its own <see cref="BatchFileWorkflow"/>.
///
/// How it is started: a Temporal Schedule ("ftp-poller", created by the bootstrap service) starts one short run of
/// this workflow every POLL_INTERVAL_SECONDS (default 10 s), with overlap policy Skip, so runs never pile up. That
/// replaces an infinite loop or an OS cron job: the schedule is durable, pausable, back-fillable and visible in the UI,
/// and each run is short and bounded.
///
/// What one run does:
/// <list type="number">
/// <item>Activity <c>Ingest.ListReadyFiles</c> asks the file service which uploads are complete.</item>
/// <item>For each file, start a child <see cref="BatchFileWorkflow"/> whose ID is derived from the file's declared
///       SHA-256, with ParentClosePolicy.Abandon so the batch outlives this short poll run. If a workflow for that
///       content is already running, Temporal rejects the start: two copies of the same file can never be processed
///       concurrently.</item>
/// <item>Return a summary (files seen, started, already running), visible as this run's result in the UI.</item>
/// </list>
/// </summary>
[Workflow]
public class FtpPollerWorkflow
{
    [WorkflowRun]
    public async Task<PollerResult> RunAsync(PollerInput input)
    {
        // ── Activity: Ingest.ListReadyFiles (task queue toll-ingest, run by the ingest workers) ─────────────────
        // Asks the batch file service (FTP; simulated over HTTP in the demo) for files in incoming/ whose .sha256
        // sidecar exists. The sender writes the sidecar LAST, so its presence means "upload finished".
        // Returns each file's name, size and declared SHA-256 (read from the sidecar).
        // Lists at most MaxFilesPerPoll (POLL_MAX_FILES, default 50) per poll, to avoid overloading the batch
        // workflow fan-out.
        IReadOnlyList<ReadyFile> files;
        try
        {
            files = await Workflow.ExecuteActivityAsync(
                (IngestActivities a) => a.ListReadyFilesAsync(new ListReadyFilesRequest(input.MaxFilesPerPoll)),
                ActivityProfiles.FileListing()); // FileListing() returns ActivityOptions with queue, timeouts, and retry policy (30 s per attempt, 1 min overall)
        }
        catch (ActivityFailureException ex)
        {
            // The file service stayed unavailable for the whole minute. Don't fail the scheduled run: the next tick
            // (seconds away) simply tries again. (Alert on this via logs/metrics.)
            Workflow.Logger.LogWarning("Batch file service unavailable this poll: {Error}", ex.InnerException?.Message);
            return new PollerResult(0, [], [], ex.InnerException?.Message ?? ex.Message);
        }

        // ── Start one BatchFileWorkflow (child workflow) per ready file ───────────────────────────────────────
        // All starts are issued together and awaited with Workflow.WhenAllAsync (the deterministic version of
        // Task.WhenAll). We wait only until each child has STARTED, not until it finishes: the batch then runs on its own.
        var started = new List<string>();
        var running = new List<string>();
        var tasks = files.Select(async f =>
        {
            try
            {
                await Workflow.StartChildWorkflowAsync(
                    (BatchFileWorkflow wf) => wf.RunAsync(new BatchFileInput(f.FileName, f.DeclaredSha256, input.Policy, null)),
                    new ChildWorkflowOptions
                    {
                        // batch-{sha256}: one workflow ID per file CONTENT, so a renamed copy maps to the same ID.
                        Id = WorkflowIds.Batch(f.DeclaredSha256),

                        // Workflows (unlike activities) run on the orchestrator workers.
                        TaskQueue = TaskQueues.Orchestration,

                        // The batch keeps running after this poll run completes a moment from now.
                        ParentClosePolicy = ParentClosePolicy.Abandon,

                        // AllowDuplicate: a *closed* batch with the same content may be re-run; the durable
                        // Postgres claim then classifies it as Duplicate (or lets a corrected re-upload through).
                        // A *running* one is always rejected (WorkflowAlreadyStartedException).
                        // Race: this poll may have listed the file just before the previous run moved it out of
                        // incoming/, and start a new run after that run closed. The new run finds the file gone and
                        // ends as AlreadyHandled (see Ingest.StageBatchFile) instead of retrying forever.
                        IdReusePolicy = WorkflowIdReusePolicy.AllowDuplicate,

                        // Shown in the Web UI's workflow list.
                        StaticSummary = $"Batch file {f.FileName}",
                    });
                started.Add(f.FileName);
            }
            catch (WorkflowAlreadyStartedException)
            {
                // A batch for this content is still running (e.g. a big file picked up by an earlier poll): skip it.
                running.Add(f.FileName);
            }
        }).ToList();
        await Workflow.WhenAllAsync(tasks);

        if (started.Count > 0)
        {
            Workflow.Logger.LogInformation("Poll found {Seen} ready files; started {Started}", files.Count, started.Count);
        }

        return new PollerResult(files.Count, started, running, null);
    }
}
