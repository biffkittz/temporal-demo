using Temporalio.Common;
using Temporalio.Worker;
using TollProcessing.Core.Workflows;

namespace TollProcessing.Tests;

/// <summary>
/// Replay safety gate. Every history under Histories/ was recorded from real executions (see
/// scripts/export-histories.sh). The CURRENT workflow code must replay each one without a non-determinism
/// error - otherwise deploying this build would break workflows that are already in flight.
///
/// Histories/v1 were captured BEFORE the "IOP rejected → bill the plate owner" change, and Histories/v2 BEFORE the
/// IOP-deadline fix ("final check when the hub was unreachable"). Both changes are guarded by Workflow.Patched(...)
/// and these tests prove the guards work.
/// </summary>
public class ReplayTests
{
    private static readonly string Root = Path.Combine(AppContext.BaseDirectory, "Histories");

    public static TheoryData<string> HistoryFiles()
    {
        var data = new TheoryData<string>();
        foreach (var file in Directory.EnumerateFiles(Root, "*.json", SearchOption.AllDirectories).Order())
        {
            data.Add(Path.GetRelativePath(Root, file));
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(HistoryFiles))]
    public async Task Current_code_replays_recorded_history(string relativePath)
    {
        var json = await File.ReadAllTextAsync(Path.Combine(Root, relativePath));
        var history = WorkflowHistory.FromJson(Path.GetFileNameWithoutExtension(relativePath), json);

        var replayer = new WorkflowReplayer(new WorkflowReplayerOptions()
            .AddWorkflow<FtpPollerWorkflow>()
            .AddWorkflow<BatchFileWorkflow>()
            .AddWorkflow<TollTransactionWorkflow>());

        // Throws (fails the test) on any non-determinism.
        await replayer.ReplayWorkflowAsync(history);
    }
}
