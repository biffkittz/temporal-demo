using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Temporalio.Activities;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.OperatorService.V1;
using Temporalio.Exceptions;
using Temporalio.Testing;
using Temporalio.Worker;
using TollProcessing.Core;
using TollProcessing.Core.Activities;
using TollProcessing.Core.Models;
using TollProcessing.Core.Workflows;

namespace TollProcessing.Tests;

/// <summary>
/// A real Temporal dev server (same binary as the demo) started once per test run. Uses the `temporal` CLI
/// on PATH if present, otherwise the SDK downloads it. Custom search attributes are registered up front -
/// an unknown attribute makes every workflow task fail and retry forever (WFT failures never fail a workflow).
/// </summary>
public sealed class DevServerFixture : IAsyncLifetime
{
    public WorkflowEnvironment Env { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        var cli = Environment.GetEnvironmentVariable("PATH")?.Split(':')
            .Select(dir => Path.Combine(dir, "temporal"))
            .FirstOrDefault(File.Exists);
        Env = await WorkflowEnvironment.StartLocalAsync(new()
        {
            DevServerOptions = new() { ExistingPath = cli, LogLevel = "error" },
            SearchAttributes =
            [
                TollSearchAttributes.BatchId, TollSearchAttributes.TollStatus,
                TollSearchAttributes.TxnKind, TollSearchAttributes.AccountId,
            ],
        });
    }

    public async Task DisposeAsync() => await Env.ShutdownAsync();
}

/// <summary>
/// Time-skipping test server: durable timers (e.g. a 48h review SLA) fire instantly while the test waits on
/// a result. Used only where skipping time is the point of the test.
/// </summary>
public sealed class TimeSkippingFixture : IAsyncLifetime
{
    public WorkflowEnvironment Env { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        Env = await WorkflowEnvironment.StartTimeSkippingAsync();
        var request = new AddSearchAttributesRequest { Namespace = Env.Client.Options.Namespace };
        foreach (var name in new[] { "BatchId", "TollStatus", "TxnKind", "AccountId" })
        {
            request.SearchAttributes[name] = IndexedValueType.Keyword;
        }

        await Env.Client.Connection.OperatorService.AddSearchAttributesAsync(request);
    }

    public async Task DisposeAsync() => await Env.ShutdownAsync();
}

[CollectionDefinition(Name)]
public sealed class DevServerCollection : ICollectionFixture<DevServerFixture>
{
    public const string Name = "temporal-dev-server";
}

[CollectionDefinition(Name)]
public sealed class TimeSkippingCollection : ICollectionFixture<TimeSkippingFixture>
{
    public const string Name = "temporal-time-skipping";
}

public enum HubReply
{
    Answer,
    Pending,
    Maintenance,
    Hang,
    Unexpected,
}

/// <summary>
/// Stub implementations registered under the SAME activity names as production. Workflows are tested in
/// isolation from every external system; behaviour is driven by the public fields.
/// </summary>
public sealed class StubActivities
{
    public AccountInfo? TransponderAccount = Account("ACCT-000001", "tok_visa_1");
    public AccountInfo? PlateAccount;
    public VehicleOwner? Owner = new("ABC1234", "TX", "Pat Doe", "1 Main St");
    public bool ChargeApproved = true;
    public string IopStatus = "Accepted";

    /// <summary>Scripted IOP Hub: 1-based disposition call number (counted across attempts AND separate activities) → reply.</summary>
    public Func<int, HubReply> IopHub = _ => HubReply.Answer;
    public TimeSpan IopMaintenanceRetryAfter = TimeSpan.FromHours(8);
    public TimeSpan IopHangFor = TimeSpan.FromSeconds(5);
    private int iopPolls;
    private int iopDispositionActivities;
    public List<TollTransaction> Staged = [];
    public Exception? StageFailure;
    public StageBatchResult? StageResult;

    public ConcurrentQueue<ChargeRequest> Charges { get; } = new();
    public ConcurrentQueue<InvoiceRequest> Invoices { get; } = new();
    public ConcurrentQueue<LedgerPostingRequest> Ledger { get; } = new();
    public ConcurrentQueue<FileDispositionRequest> Dispositions { get; } = new();
    public ConcurrentQueue<BatchStatusUpdate> BatchStatuses { get; } = new();
    public ConcurrentQueue<string> DmvLookups { get; } = new();

    public static AccountInfo Account(string id, string? token) => new(id, "Sam Rider", "sam@example.com", "2 Elm St", token is not null, token, "Active");

    [Activity("Accounts.LookupByTransponder")]
    public AccountInfo? LookupByTransponder(string transponderId) => TransponderAccount;

    [Activity("Accounts.LookupByPlate")]
    public AccountInfo? LookupByPlate(PlateLookup plate) => PlateAccount;

    [Activity("Dmv.LookupOwner")]
    public VehicleOwner? LookupOwner(PlateLookup plate)
    {
        DmvLookups.Enqueue($"{plate.PlateState}-{plate.PlateNumber}");
        return Owner;
    }

    [Activity("Payments.Charge")]
    public ChargeResult Charge(ChargeRequest request)
    {
        Charges.Enqueue(request);
        return new ChargeResult($"ch_{request.IdempotencyKey}", ChargeApproved, ChargeApproved ? null : "expired_card", false);
    }

    [Activity("Invoicing.SendInvoice")]
    public InvoiceResult SendInvoice(InvoiceRequest request)
    {
        Invoices.Enqueue(request);
        return new InvoiceResult($"INV-{request.IdempotencyKey}", false);
    }

    [Activity("Iop.Submit")]
    public IopSubmission Submit(IopSubmitRequest request) => new($"IOP-{request.TransactionId}", false);

    /// <summary>Failures are shaped like production's: Benign pending; maintenance with NextRetryDelay (tests pick a delay past the deadline).</summary>
    [Activity("Iop.GetDisposition")]
    public async Task<IopDisposition> GetDispositionAsync(string submissionId)
    {
        var ctx = ActivityExecutionContext.Current;
        if (ctx.Info.Attempt == 1)
        {
            Interlocked.Increment(ref iopDispositionActivities);
        }

        switch (IopHub(Interlocked.Increment(ref iopPolls)))
        {
            case HubReply.Pending:
                throw new ApplicationFailureException("pending", ErrorTypes.DispositionPending, category: ApplicationErrorCategory.Benign);
            case HubReply.Maintenance:
                throw new ApplicationFailureException(
                    "IOP Hub unavailable (HTTP 503, maintenance)", ErrorTypes.ServiceInMaintenance, nextRetryDelay: IopMaintenanceRetryAfter);
            case HubReply.Unexpected:
                throw new ApplicationFailureException("IOP Hub sent an unrecognized disposition status \"InReview\"", ErrorTypes.UnexpectedIopStatus);
            case HubReply.Hang:
                await Task.Delay(IopHangFor, ctx.CancellationToken);
                throw new HttpRequestException("IOP Hub did not respond");
            default:
                return new IopDisposition(submissionId, IopStatus, IopStatus == "Rejected" ? "Tag not valid at home agency" : null);
        }
    }

    public int IopDispositionCalls => Volatile.Read(ref iopPolls);

    /// <summary>Distinct Iop.GetDisposition activities scheduled (retries of one activity count once).</summary>
    public int IopDispositionActivities => Volatile.Read(ref iopDispositionActivities);

    [Activity("Ledger.Post")]
    public LedgerPostingResult Post(LedgerPostingRequest request)
    {
        Ledger.Enqueue(request);
        return new LedgerPostingResult(true, 1, 1);
    }

    [Activity("Ingest.ListReadyFiles")]
    public IReadOnlyList<ReadyFile> ListReadyFiles(ListReadyFilesRequest request) => [];

    [Activity("Ingest.StageBatchFile")]
    public StageBatchResult StageBatchFile(StageBatchRequest request)
    {
        if (StageFailure is not null)
        {
            throw StageFailure;
        }

        if (StageResult is not null)
        {
            return StageResult;
        }

        return new StageBatchResult(StageOutcome.Staged, Staged[0].BatchId, "PLZ01", Staged.Count, Staged.Sum(t => t.AmountCents), null);
    }

    [Activity("Ingest.DispositionFile")]
    public void DispositionFile(FileDispositionRequest request) => Dispositions.Enqueue(request);

    [Activity("Batch.LoadStagedPage")]
    public IReadOnlyList<TollTransaction> LoadStagedPage(LoadPageRequest request) =>
        Staged.Where(t => t.Seq > request.AfterSeq).OrderBy(t => t.Seq).Take(request.Take).ToList();

    [Activity("Batch.MarkStatus")]
    public void MarkStatus(BatchStatusUpdate update) => BatchStatuses.Enqueue(update);
}

public static class TestData
{
    public static TollTransaction Txn(
        string id = "B1-000001",
        string? transponder = null,
        string? agency = null,
        string? plate = "ABC1234",
        double? confidence = 0.98,
        int seq = 1,
        string batch = "B1") =>
        new(id, batch, seq, "PLZ01", 2, new DateTimeOffset(2026, 12, 1, 8, 30, 0, TimeSpan.Zero), 2, 275, transponder, agency, plate, plate is null ? null : "TX", plate is null ? null : confidence, plate is null ? null : "img-x");

    /// <summary>Production semantics, but short timers so assertions are readable.</summary>
    public static ProcessingPolicy Policy => ProcessingPolicy.Production with
    {
        IopDispositionPollInterval = TimeSpan.FromSeconds(1),
        IopDispositionDeadline = TimeSpan.FromHours(1),
    };

    /// <summary>Runs one worker per task queue (exactly like production routing) for the duration of the test.</summary>
    public static async Task RunWithWorkersAsync(WorkflowEnvironment env, StubActivities stubs, Func<Task> test, ILoggerFactory? logs = null)
    {
        using var cts = new CancellationTokenSource();
        var workers = TaskQueues.All.Select(queue =>
        {
            var options = new TemporalWorkerOptions(queue) { LoggerFactory = logs }.AddAllActivities(stubs);
            if (queue == TaskQueues.Orchestration)
            {
                options.AddWorkflow<FtpPollerWorkflow>().AddWorkflow<BatchFileWorkflow>().AddWorkflow<TollTransactionWorkflow>();
            }

            return new TemporalWorker(env.Client, options);
        }).ToList();

        var running = workers.Select(w => w.ExecuteAsync(cts.Token)).ToList();
        try
        {
            await test();
        }
        finally
        {
            cts.Cancel();
            try
            {
                await Task.WhenAll(running);
            }
            catch (OperationCanceledException)
            {
            }

            workers.ForEach(w => w.Dispose());
        }
    }
}

/// <summary>Collects every log line (message and exception) written by the workers it is given to.</summary>
public sealed class CapturedLogs : ILoggerFactory, ILogger
{
    public ConcurrentQueue<string> Lines { get; } = new();

    public ILogger CreateLogger(string categoryName) => this;

    public void AddProvider(ILoggerProvider provider)
    {
    }

    public void Dispose()
    {
    }

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
        Lines.Enqueue($"{formatter(state, exception)} {exception}");
}
