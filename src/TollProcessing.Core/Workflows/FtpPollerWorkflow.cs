using Microsoft.Extensions.Logging;
using Temporalio.Api.Enums.V1;
using ParentClosePolicy = Temporalio.Workflows.ParentClosePolicy;
using Temporalio.Exceptions;
using Temporalio.Workflows;
using TollProcessing.Core.Activities;
using TollProcessing.Core.Models;

namespace TollProcessing.Core.Workflows;

/// <summary>
/// Started by a Temporal Schedule (overlap policy = Skip), not an infinite loop or OS cron: the schedule is
/// durable, pausable, back-fillable and visible in the UI. Each run is short-lived and bounded.
///
/// For every ready file it starts a <see cref="BatchFileWorkflow"/> whose ID is derived from the file's
/// declared SHA-256, with ParentClosePolicy.Abandon so the batch outlives this short poll run. If a workflow
/// for that content is already running, Temporal rejects the start - two copies of the same file can never be
/// processed concurrently.
/// </summary>
[Workflow]
public class FtpPollerWorkflow
{
    [WorkflowRun]
    public async Task<PollerResult> RunAsync(PollerInput input)
    {
        IReadOnlyList<ReadyFile> files;
        try
        {
            files = await Workflow.ExecuteActivityAsync(
                (IngestActivities a) => a.ListReadyFilesAsync(new ListReadyFilesRequest(input.MaxFilesPerPoll)),
                ActivityProfiles.FileListing()); // FileListing() returns ActivityOptions with queue, timeouts, and retry policy
        }
        catch (ActivityFailureException ex)
        {
            // Don't fail the scheduled run: the next tick retries. (Alert on this via logs/metrics.)
            Workflow.Logger.LogWarning("Batch file service unavailable this poll: {Error}", ex.InnerException?.Message);
            return new PollerResult(0, [], [], ex.InnerException?.Message ?? ex.Message);
        }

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
                        Id = WorkflowIds.Batch(f.DeclaredSha256),
                        TaskQueue = TaskQueues.Orchestration,
                        ParentClosePolicy = ParentClosePolicy.Abandon,

                        // AllowDuplicate: a *closed* batch with the same content may be re-run; the durable
                        // Postgres claim then classifies it as Duplicate (or lets a corrected re-upload through).
                        // A *running* one is always rejected (WorkflowAlreadyStartedException).
                        IdReusePolicy = WorkflowIdReusePolicy.AllowDuplicate,
                        StaticSummary = $"Batch file {f.FileName}",
                    });
                started.Add(f.FileName);
            }
            catch (WorkflowAlreadyStartedException)
            {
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
