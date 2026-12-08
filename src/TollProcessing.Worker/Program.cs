using Npgsql;
using Temporalio.Extensions.Hosting;
using Temporalio.Runtime;
using TollProcessing.Core;
using TollProcessing.Core.Activities;
using TollProcessing.Core.Clients;
using TollProcessing.Core.Data;
using TollProcessing.Core.Workflows;
using TollProcessing.Worker;

// ─────────────────────────────────────────────────────────────────────────────────────────────────────────────
// One image, many roles. WORKER_ROLE (comma-separated) decides which task queue(s) this process polls:
//   orchestrator | ingest | payments | iop | core | all      (+ "bootstrap": one-shot schedule setup)
// Each role is its own docker-compose service so it can be scaled and tuned independently.
// ─────────────────────────────────────────────────────────────────────────────────────────────────────────────
var settings = WorkerSettings.FromEnvironment();

if (settings.Roles.Contains("bootstrap"))
{
    await Bootstrap.RunAsync(settings);
    return;
}

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.ClearProviders();
builder.Logging.AddSimpleConsole(o =>
{
    o.SingleLine = true;
    o.TimestampFormat = "HH:mm:ss ";
    o.IncludeScopes = false;
});
builder.Logging.AddFilter("System.Net.Http", LogLevel.Warning);
builder.Logging.AddFilter("Microsoft", LogLevel.Warning);

// Temporal SDK metrics (schedule-to-start latency, slots, sticky cache, failures...) on a Prometheus endpoint.
var runtime = new TemporalRuntime(new TemporalRuntimeOptions
{
    Telemetry = new TelemetryOptions { Metrics = new MetricsOptions(new PrometheusOptions(settings.MetricsBindAddress)) },
});

builder.Services.AddTemporalClient(o =>
{
    o.TargetHost = settings.TemporalAddress;
    o.Namespace = settings.Namespace;
    o.Runtime = runtime;
});

// External systems. Plain HttpClients - NO resilience/retry handlers: Temporal owns retries.
// Every call made from an activity ends just before that attempt's deadline (AttemptDeadlineHandler), so a hung call
// frees its worker slot before the server times the attempt out. HttpClient.Timeout is only a backstop, set to the
// longest single-call budget of the activities using each client (StartToClose, or the heartbeat timeout for staging).
// The batch-file download is the exception: it streams, so this timeout covers only its headers, and each read of the
// body gets its own deadline instead (AttemptDeadlineHandler.ReadBodyAsync).
var ext = ExternalServicesOptions.FromBaseUrl(settings.MockServicesUrl);
builder.Services.AddTransient<AttemptDeadlineHandler>();
builder.Services.ConfigureHttpClientDefaults(http => http.AddHttpMessageHandler<AttemptDeadlineHandler>());
builder.Services.AddHttpClient<FileServiceClient>(c => { c.BaseAddress = new Uri(ext.FileServiceUrl); c.Timeout = TimeSpan.FromSeconds(30); });
builder.Services.AddHttpClient<AccountsClient>(c => { c.BaseAddress = new Uri(ext.AccountsUrl); c.Timeout = TimeSpan.FromSeconds(10); });
builder.Services.AddHttpClient<DmvClient>(c => { c.BaseAddress = new Uri(ext.DmvUrl); c.Timeout = TimeSpan.FromSeconds(10); });
builder.Services.AddHttpClient<PaymentGatewayClient>(c => { c.BaseAddress = new Uri(ext.PaymentGatewayUrl); c.Timeout = TimeSpan.FromSeconds(10); });
builder.Services.AddHttpClient<InvoicingClient>(c => { c.BaseAddress = new Uri(ext.InvoicingUrl); c.Timeout = TimeSpan.FromSeconds(15); });
builder.Services.AddHttpClient<IopHubClient>(c => { c.BaseAddress = new Uri(ext.IopHubUrl); c.Timeout = TimeSpan.FromSeconds(15); });
builder.Services.AddHttpClient("chaos", c => { c.BaseAddress = new Uri(ext.ChaosUrl); c.Timeout = TimeSpan.FromSeconds(2); });
builder.Services.AddSingleton(sp => new DemoFaultClient(sp.GetRequiredService<IHttpClientFactory>().CreateClient("chaos")));

builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(settings.PostgresConnection));
builder.Services.AddSingleton<BatchRepository>();
builder.Services.AddSingleton<LedgerRepository>();

var all = settings.Roles.Contains("all");

if (all || settings.Roles.Contains("orchestrator"))
{
    // Workflow-only worker: deterministic code, no IO. Sized by cache (sticky execution) and WFT slots.
    builder.Services.AddHostedTemporalWorker(TaskQueues.Orchestration)
        .AddWorkflow<FtpPollerWorkflow>()
        .AddWorkflow<BatchFileWorkflow>()
        .AddWorkflow<TollTransactionWorkflow>()
        .ConfigureOptions(o =>
        {
            o.MaxConcurrentWorkflowTasks = settings.Int("ORCH_MAX_CONCURRENT_WFT", 100);
            o.MaxCachedWorkflows = settings.Int("ORCH_MAX_CACHED_WORKFLOWS", 5000);
            o.GracefulShutdownTimeout = TimeSpan.FromSeconds(10);
        });
}

if (all || settings.Roles.Contains("ingest"))
{
    // Big files, XML parsing, bulk inserts: few at a time per host; scale out hosts instead.
    builder.Services.AddHostedTemporalWorker(TaskQueues.Ingest)
        .AddScopedActivities<IngestActivities>()
        .ConfigureOptions(o =>
        {
            o.MaxConcurrentActivities = settings.Int("INGEST_MAX_CONCURRENT", 4);
            o.GracefulShutdownTimeout = TimeSpan.FromSeconds(30);
        });
}

if (all || settings.Roles.Contains("payments"))
{
    // MaxTaskQueueActivitiesPerSecond is enforced by the SERVER across every worker on this queue, so
    // scaling payment workers out never exceeds the gateway's contractual rate limit.
    builder.Services.AddHostedTemporalWorker(TaskQueues.Payments)
        .AddScopedActivities<PaymentActivities>()
        .ConfigureOptions(o =>
        {
            o.MaxConcurrentActivities = settings.Int("PAYMENTS_MAX_CONCURRENT", 50);
            o.MaxTaskQueueActivitiesPerSecond = settings.Double("PAYMENTS_TQ_RATE_LIMIT", 20); // update this to match the API's contractual rate limit
            o.GracefulShutdownTimeout = TimeSpan.FromSeconds(20);
        });
}

if (all || settings.Roles.Contains("iop"))
{
    builder.Services.AddHostedTemporalWorker(TaskQueues.Iop)
        .AddScopedActivities<IopActivities>()
        .ConfigureOptions(o =>
        {
            o.MaxConcurrentActivities = settings.Int("IOP_MAX_CONCURRENT", 50);
            o.MaxTaskQueueActivitiesPerSecond = settings.Double("IOP_TQ_RATE_LIMIT", 30);
            o.GracefulShutdownTimeout = TimeSpan.FromSeconds(20);
        });
}

if (all || settings.Roles.Contains("core"))
{
    builder.Services.AddHostedTemporalWorker(TaskQueues.Core)
        .AddScopedActivities<BatchActivities>()
        .AddScopedActivities<LookupActivities>()
        .AddScopedActivities<InvoiceActivities>()
        .AddScopedActivities<LedgerActivities>()
        .ConfigureOptions(o =>
        {
            o.MaxConcurrentActivities = settings.Int("CORE_MAX_CONCURRENT", 100);
            o.GracefulShutdownTimeout = TimeSpan.FromSeconds(20);
        });
}

var host = builder.Build();
host.Services.GetRequiredService<ILoggerFactory>().CreateLogger("Startup").LogInformation(
    "Worker roles [{Roles}] connecting to {Temporal} (namespace {Namespace}); metrics on http://{Metrics}/metrics",
    string.Join(",", settings.Roles), settings.TemporalAddress, settings.Namespace, settings.MetricsBindAddress);
await host.RunAsync();
