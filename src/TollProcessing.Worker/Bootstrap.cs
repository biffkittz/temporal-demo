using Temporalio.Api.Enums.V1;
using Temporalio.Api.OperatorService.V1;
using Temporalio.Client;
using Temporalio.Client.Schedules;
using Temporalio.Exceptions;
using TollProcessing.Core;
using TollProcessing.Core.Models;
using TollProcessing.Core.Workflows;

namespace TollProcessing.Worker;

/// <summary>
/// One-shot setup run by the `bootstrap` compose service:
///  1. ensure custom search attributes exist (idempotent; the dev server also registers them via CLI flags),
///  2. create - or update in place - the Temporal Schedule that drives batch-file polling.
/// Re-running is safe; that's what makes it usable from CI/CD as well.
/// </summary>
public static class Bootstrap
{
    public static async Task RunAsync(WorkerSettings settings)
    {
        var client = await ConnectWithRetryAsync(settings);

        await EnsureSearchAttributesAsync(client, settings.Namespace);

        var policy = settings.ProcessingProfile.Equals("production", StringComparison.OrdinalIgnoreCase)
            ? ProcessingPolicy.Production
            : ProcessingPolicy.Demo;
        var every = TimeSpan.FromSeconds(settings.Int("POLL_INTERVAL_SECONDS", 10));
        var input = new PollerInput(MaxFilesPerPoll: settings.Int("POLL_MAX_FILES", 50), Policy: policy);

        var schedule = new Schedule(
            Action: ScheduleActionStartWorkflow.Create(
                (FtpPollerWorkflow wf) => wf.RunAsync(input),
                new WorkflowOptions(id: "ftp-poller", taskQueue: TaskQueues.Orchestration)
                {
                    // A single poll should take seconds; bound it so a stuck run can't block future ticks (overlap=Skip).
                    ExecutionTimeout = TimeSpan.FromMinutes(5),
                }),
            Spec: new ScheduleSpec { Intervals = [new ScheduleIntervalSpec(every)] })
        {
            Policy = new SchedulePolicy
            {
                Overlap = ScheduleOverlapPolicy.Skip,
                CatchupWindow = TimeSpan.FromMinutes(1),
            },
            State = new ScheduleState { Note = $"Polls the batch file service every {every.TotalSeconds:0}s ({settings.ProcessingProfile} policy)" },
        };

        try
        {
            await client.CreateScheduleAsync(WorkflowIds.PollerSchedule, schedule);
            Console.WriteLine($"Created schedule '{WorkflowIds.PollerSchedule}' (every {every.TotalSeconds:0}s, overlap=Skip, policy={settings.ProcessingProfile}).");
        }
        catch (ScheduleAlreadyRunningException)
        {
            await client.GetScheduleHandle(WorkflowIds.PollerSchedule).UpdateAsync(_ => new ScheduleUpdate(schedule));
            Console.WriteLine($"Updated existing schedule '{WorkflowIds.PollerSchedule}' in place.");
        }

        Console.WriteLine($"Processing policy: {policy}");
    }

    private static async Task EnsureSearchAttributesAsync(TemporalClient client, string ns)
    {
        var request = new AddSearchAttributesRequest { Namespace = ns };
        foreach (var name in new[] { "BatchId", "TollStatus", "TxnKind", "AccountId" })
        {
            request.SearchAttributes[name] = IndexedValueType.Keyword;
        }

        try
        {
            await client.Connection.OperatorService.AddSearchAttributesAsync(request);
            Console.WriteLine("Registered custom search attributes.");
        }
        catch (RpcException ex) when (ex.Code is RpcException.StatusCode.AlreadyExists or RpcException.StatusCode.InvalidArgument)
        {
            Console.WriteLine("Custom search attributes already registered.");
        }
    }

    private static async Task<TemporalClient> ConnectWithRetryAsync(WorkerSettings settings)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await TemporalClient.ConnectAsync(new TemporalClientConnectOptions(settings.TemporalAddress) { Namespace = settings.Namespace });
            }
            catch (Exception ex) when (attempt < 60)
            {
                Console.WriteLine($"Waiting for Temporal at {settings.TemporalAddress} ({ex.Message})");
                await Task.Delay(TimeSpan.FromSeconds(2));
            }
        }
    }
}
