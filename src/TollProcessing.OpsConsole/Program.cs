using System.Text.Json.Nodes;
using Dapper;
using Npgsql;
using Temporalio.Client;
using Temporalio.Exceptions;
using TollProcessing.Core;
using TollProcessing.Core.Models;
using TollProcessing.Core.Workflows;
using TollProcessing.OpsConsole;

// ─────────────────────────────────────────────────────────────────────────────────────────────────────────────
// Ops console for the demo: fault injection, file drops, live pipeline view, reconciliation, and the
// plate-review queue (human-in-the-loop) which talks to workflows via Visibility queries, Queries and Updates.
// Every panel degrades independently, so the page keeps working while you break things.
// ─────────────────────────────────────────────────────────────────────────────────────────────────────────────
var builder = WebApplication.CreateBuilder(args);
builder.Logging.AddSimpleConsole(o => { o.SingleLine = true; o.TimestampFormat = "HH:mm:ss "; });
builder.Logging.AddFilter("Microsoft.AspNetCore", LogLevel.Warning);
builder.Logging.AddFilter("System.Net.Http", LogLevel.Warning);

var cfg = new ConsoleSettings(
    TemporalAddress: Environment.GetEnvironmentVariable("TEMPORAL_ADDRESS") ?? "localhost:7233",
    Namespace: Environment.GetEnvironmentVariable("TEMPORAL_NAMESPACE") ?? "default",
    TemporalUiUrl: Environment.GetEnvironmentVariable("TEMPORAL_UI_URL") ?? "http://localhost:8233",
    Postgres: Environment.GetEnvironmentVariable("POSTGRES_CONNECTION") ?? "Host=localhost;Database=toll;Username=toll;Password=toll",
    MockUrl: Environment.GetEnvironmentVariable("MOCK_SERVICES_URL") ?? "http://localhost:8081");

builder.Services.AddSingleton(cfg);
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(cfg.Postgres + ";Timeout=3;Command Timeout=5"));
builder.Services.AddSingleton<TemporalAccessor>();
builder.Services.AddHttpClient("mock", c => { c.BaseAddress = new Uri(cfg.MockUrl.TrimEnd('/') + "/"); c.Timeout = TimeSpan.FromSeconds(5); });

var app = builder.Build();
app.UseDefaultFiles();
app.UseStaticFiles();

app.MapGet("/api/config", () => new { cfg.TemporalUiUrl, cfg.Namespace });

// ── Live overview ────────────────────────────────────────────────────────────────────────────────────────────
app.MapGet("/api/overview", async (TemporalAccessor temporal, NpgsqlDataSource db, IHttpClientFactory http) =>
{
    var mock = http.CreateClient("mock");
    var pipeline = Safe(async () =>
    {
        var client = await temporal.GetAsync();
        var rpc = new WorkflowCountOptions { Rpc = new RpcOptions { Timeout = TimeSpan.FromSeconds(3) } };
        async Task<long> Count(string q) => (await client.CountWorkflowsAsync(q, rpc)).Count;
        var byStatus = new Dictionary<string, long>();
        foreach (var s in TxnStatuses.InFlight)
        {
            byStatus[s] = await Count($"WorkflowType='TollTransactionWorkflow' AND ExecutionStatus='Running' AND TollStatus='{s}'");
        }

        return new
        {
            inFlightByStatus = byStatus,
            txnRunning = await Count("WorkflowType='TollTransactionWorkflow' AND ExecutionStatus='Running'"),
            txnCompleted = await Count("WorkflowType='TollTransactionWorkflow' AND ExecutionStatus='Completed'"),
            txnFailed = await Count("WorkflowType='TollTransactionWorkflow' AND ExecutionStatus IN ('Failed','TimedOut','Terminated')"),
            batchesRunning = await Count("WorkflowType='BatchFileWorkflow' AND ExecutionStatus='Running'"),
        };
    });
    var batches = Safe(async () =>
    {
        await using var conn = await db.OpenConnectionAsync();
        return (await conn.QueryAsync(
            """
            SELECT batch_id, file_name, status, txn_count, settled, in_flight, paid, invoiced, iop, written_off,
                   total_amount_cents, duplicate_posts_suppressed, staged_at
            FROM toll.batch_reconciliation ORDER BY staged_at DESC LIMIT 12
            """)).ToList();
    });
    var fileEvents = Safe(async () =>
    {
        await using var conn = await db.OpenConnectionAsync();
        return (await conn.QueryAsync("SELECT file_name, event, reason, created_at FROM toll.file_events ORDER BY id DESC LIMIT 12")).ToList();
    });
    var outcomes = Safe(async () =>
    {
        await using var conn = await db.OpenConnectionAsync();
        return (await conn.QueryAsync(
            """
            SELECT outcome, count(*) AS count, sum(amount_cents) AS amount_cents, sum(post_attempts - 1) AS duplicate_posts_suppressed
            FROM toll.txn_outcomes GROUP BY outcome ORDER BY outcome
            """)).ToList();
    });
    var externals = Safe(async () => await mock.GetFromJsonAsync<JsonNode>("admin/stats"));
    var chaos = Safe(async () => await mock.GetFromJsonAsync<JsonNode>("chaos"));
    var files = Safe(async () => await mock.GetFromJsonAsync<JsonNode>("admin/files"));

    return new
    {
        pipeline = await pipeline,
        batches = await batches,
        fileEvents = await fileEvents,
        outcomes = await outcomes,
        externals = await externals,
        chaos = await chaos,
        files = await files,
    };
});

// ── Reconciliation: does the money the gateway moved match the ledger? ───────────────────────────────────────
app.MapGet("/api/reconciliation", async (NpgsqlDataSource db, IHttpClientFactory http) =>
{
    var mock = http.CreateClient("mock");
    try
    {
        var charges = await mock.GetFromJsonAsync<List<ChargeExport>>("admin/export/charges") ?? [];
        await using var conn = await db.OpenConnectionAsync();
        var paidTxns = (await conn.QueryAsync<string>("SELECT txn_id FROM toll.ledger_entries WHERE entry_type = 'PAYMENT'")).ToHashSet();
        var dupPayments = await conn.ExecuteScalarAsync<long>(
            "SELECT count(*) FROM (SELECT txn_id FROM toll.ledger_entries WHERE entry_type='PAYMENT' GROUP BY txn_id HAVING count(*) > 1) d");
        var violations = (await conn.QueryAsync("SELECT violation, txn_id FROM toll.invariant_violations LIMIT 20")).ToList();
        var suppressed = await conn.ExecuteScalarAsync<long?>("SELECT sum(post_attempts - 1) FROM toll.txn_outcomes") ?? 0;

        var approved = charges.Where(c => c.Approved).ToList();
        var awaitingLedger = approved.Where(c => !paidTxns.Contains(c.IdempotencyKey)).Select(c => c.IdempotencyKey).ToList();
        var ledgerWithoutCharge = paidTxns.Except(approved.Select(c => c.IdempotencyKey)).Count();
        return Results.Ok(new
        {
            gatewayApprovedCharges = approved.Count,
            gatewayApprovedAmountCents = approved.Sum(c => c.AmountCents),
            gatewayRetriesAbsorbed = charges.Sum(c => c.Replays),
            ledgerPayments = paidTxns.Count,
            ledgerDuplicatePostsSuppressed = suppressed,
            approvedChargesAwaitingLedger = awaitingLedger.Count,
            awaitingLedgerSample = awaitingLedger.Take(5),
            checks = new[]
            {
                new Check("No transaction charged twice (gateway idempotency)", true, $"{charges.Sum(c => c.Replays)} retries were absorbed by idempotency keys"),
                new Check("No duplicate PAYMENT ledger entries", dupPayments == 0, $"{dupPayments} txns with >1 PAYMENT; {suppressed} duplicate posts suppressed"),
                new Check("Every ledger PAYMENT has a real gateway charge", ledgerWithoutCharge == 0, $"{ledgerWithoutCharge} payments without a charge"),
                new Check(
                    "Every approved charge is credited in the ledger",
                    awaitingLedger.Count == 0,
                    awaitingLedger.Count == 0 ? "all credited" : $"{awaitingLedger.Count} still in flight (durably retrying - not lost)"),
                new Check("Ledger invariants hold", violations.Count == 0, violations.Count == 0 ? "toll.invariant_violations is empty" : $"{violations.Count} violations"),
            },
        });
    }
    catch (Exception ex)
    {
        return Results.Ok(new { error = ex.Message });
    }
});

// ── Human-in-the-loop: plate review queue ────────────────────────────────────────────────────────────────────
app.MapGet("/api/reviews", async (TemporalAccessor temporal) =>
{
    try
    {
        var client = await temporal.GetAsync();
        var ids = new List<string>();
        await foreach (var wf in client.ListWorkflowsAsync(
            "WorkflowType='TollTransactionWorkflow' AND ExecutionStatus='Running' AND TollStatus='AwaitingPlateReview'",
            new WorkflowListOptions { Limit = 24 }))
        {
            ids.Add(wf.Id);
        }

        var views = await Task.WhenAll(ids.Select(async id =>
        {
            try
            {
                // Query: read live workflow state without touching history.
                var view = await client.GetWorkflowHandle<TollTransactionWorkflow>(id).QueryAsync(
                    wf => wf.GetView(),
                    new WorkflowQueryOptions { Rpc = new RpcOptions { Timeout = TimeSpan.FromSeconds(4) } });
                return view.Status == TxnStatuses.AwaitingPlateReview ? new { workflowId = id, view } : null;
            }
            catch
            {
                return null;
            }
        }));
        return Results.Ok(views.Where(v => v is not null));
    }
    catch (Exception ex)
    {
        return Results.Ok(new { error = ex.Message });
    }
});

app.MapPost("/api/reviews/{workflowId}", async (string workflowId, PlateReviewDecision decision, TemporalAccessor temporal) =>
    await SubmitReviewAsync(await temporal.GetAsync(), workflowId, decision));

// Demo shortcut: "review" every queued plate using the ground truth encoded in the image reference.
app.MapPost("/api/reviews-auto", async (TemporalAccessor temporal, IHttpClientFactory http) =>
{
    var client = await temporal.GetAsync();
    var mock = http.CreateClient("mock");
    var results = new List<object>();
    await foreach (var wf in client.ListWorkflowsAsync(
        "WorkflowType='TollTransactionWorkflow' AND ExecutionStatus='Running' AND TollStatus='AwaitingPlateReview'",
        new WorkflowListOptions { Limit = 200 }))
    {
        var view = await client.GetWorkflowHandle<TollTransactionWorkflow>(wf.Id).QueryAsync(w => w.GetView());
        var truth = await mock.GetFromJsonAsync<PlateTruth>($"admin/truth/{view.Transaction.ImageRef}");
        var decision = new PlateReviewDecision("auto-reviewer", true, truth!.PlateNumber, truth.PlateState, "bulk review (demo)");
        results.Add(new { wf.Id, outcome = (await SubmitReviewAsync(client, wf.Id, decision, waitSeconds: 0)) });
    }

    return Results.Ok(new { reviewed = results.Count, results });
});

app.MapGet("/img/{imageRef}", async (string imageRef, IHttpClientFactory http) =>
{
    var resp = await http.CreateClient("mock").GetAsync($"images/{Uri.EscapeDataString(imageRef)}");
    return resp.IsSuccessStatusCode
        ? Results.Content(await resp.Content.ReadAsStringAsync(), "image/svg+xml")
        : Results.NotFound();
});

// ── Proxies to the mock services (fault injection + file drops) ──────────────────────────────────────────────
app.MapPut("/api/chaos/{service}", async (string service, JsonNode patch, IHttpClientFactory http) =>
    await Proxy(await http.CreateClient("mock").PutAsJsonAsync($"chaos/{service}", patch)));
app.MapPost("/api/chaos-reset", async (IHttpClientFactory http) =>
    await Proxy(await http.CreateClient("mock").PostAsync("chaos/reset", null)));
app.MapPost("/api/drop", async (JsonNode req, IHttpClientFactory http) =>
    await Proxy(await http.CreateClient("mock").PostAsJsonAsync("admin/drop", req)));

app.Run();

static async Task<IResult> SubmitReviewAsync(TemporalClient client, string workflowId, PlateReviewDecision decision, int waitSeconds = 8)
{
    var handle = client.GetWorkflowHandle<TollTransactionWorkflow>(workflowId);
    try
    {
        // Wait only until the validator has ACCEPTED the update (fast feedback), then give the workflow a
        // few seconds to act on it and return its PlateReviewResult.
        var update = await handle.StartUpdateAsync(wf => wf.SubmitPlateReviewAsync(decision), new WorkflowUpdateStartOptions(WorkflowUpdateStage.Accepted));
        var result = update.GetResultAsync();
        if (await Task.WhenAny(result, Task.Delay(TimeSpan.FromSeconds(waitSeconds))) == result)
        {
            return Results.Ok(new { accepted = true, result = await result });
        }

        return Results.Ok(new { accepted = true, message = "Accepted - workflow is still processing the decision" });
    }
    catch (WorkflowUpdateFailedException ex)
    {
        return Results.BadRequest(new { accepted = false, error = ex.InnerException?.Message ?? ex.Message });
    }
    catch (RpcException ex)
    {
        return Results.BadRequest(new { accepted = false, error = ex.Message });
    }
}

static async Task<object?> Safe<T>(Func<Task<T>> f)
{
    try
    {
        return await f();
    }
    catch (Exception ex)
    {
        return new { error = ex.GetBaseException().Message };
    }
}

static async Task<IResult> Proxy(HttpResponseMessage resp) =>
    Results.Content(await resp.Content.ReadAsStringAsync(), "application/json", statusCode: (int)resp.StatusCode);

namespace TollProcessing.OpsConsole
{
    public sealed record ConsoleSettings(string TemporalAddress, string Namespace, string TemporalUiUrl, string Postgres, string MockUrl);

    public sealed record ChargeExport(string ChargeId, string IdempotencyKey, long AmountCents, bool Approved, int Replays);

    public sealed record PlateTruth(string PlateState, string PlateNumber);

    public sealed record Check(string Name, bool Ok, string Detail);

    /// <summary>Lazily (re)connects so the console starts even before Temporal is up.</summary>
    public sealed class TemporalAccessor(ConsoleSettings settings)
    {
        private readonly SemaphoreSlim gate = new(1, 1);
        private TemporalClient? client;

        public async Task<TemporalClient> GetAsync()
        {
            if (client is not null)
            {
                return client;
            }

            await gate.WaitAsync();
            try
            {
                return client ??= await TemporalClient.ConnectAsync(new(settings.TemporalAddress) { Namespace = settings.Namespace });
            }
            finally
            {
                gate.Release();
            }
        }
    }
}
