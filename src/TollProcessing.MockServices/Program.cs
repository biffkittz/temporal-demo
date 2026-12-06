using TollProcessing.MockServices;

// ─────────────────────────────────────────────────────────────────────────────────────────────────────────────
// Simulated external systems for the toll demo. NOT part of the Temporal application.
//   /files/*      batch transaction XML file service ("FTP", simulated over HTTP)
//   /accounts/*   accounts service             /dmv/*        DMV registered-owner lookup
//   /gateway/*    payment gateway (rate limited, idempotency keys)
//   /invoicing/*  invoicing service            /iop/*        IOP Hub (submit + disposition, maintenance windows)
//   /chaos/*      fault-injection control      /admin/*      file generator, exports, stats
// ─────────────────────────────────────────────────────────────────────────────────────────────────────────────
var builder = WebApplication.CreateBuilder(args);
builder.Logging.AddSimpleConsole(o => { o.SingleLine = true; o.TimestampFormat = "HH:mm:ss "; });
builder.Logging.AddFilter("Microsoft.AspNetCore", LogLevel.Warning);
builder.Services.AddSingleton<ChaosRegistry>();
builder.Services.AddSingleton<FileStore>();
builder.Services.AddSingleton<ExternalState>();

var app = builder.Build();
app.UseMiddleware<ChaosMiddleware>();

app.MapGet("/", () => Results.Text("Toll demo mock external services. See /chaos, /admin/stats."));
app.MapGet("/healthz", () => Results.Ok("ok"));

// ── Batch file service ───────────────────────────────────────────────────────────────────────────────────────
app.MapGet("/files/{folder}", (string folder, int? max, FileStore files) =>
    files.IsValidFolder(folder) ? Results.Ok(files.ListReady(folder, max ?? 100)) : Results.NotFound());

app.MapGet("/files/{folder}/{name}", (string folder, string name, FileStore files) =>
    files.IsValidFolder(folder) && files.PathOf(folder, name) is { } path
        ? Results.File(path, "application/xml")
        : Results.NotFound());

app.MapPost("/files/move", (MoveRequest m, FileStore files) =>
    !files.IsValidFolder(m.From) || !files.IsValidFolder(m.To) ? Results.BadRequest("unknown folder")
    : files.Move(m) ? Results.Ok(new { moved = true })
    : Results.NotFound(new { error = $"{m.FileName} not found in {m.From} or {m.To}" }));

// ── Accounts + DMV ───────────────────────────────────────────────────────────────────────────────────────────
app.MapGet("/accounts/by-transponder/{id}", (string id) =>
    SyntheticData.AccountByTransponder(id) is { } a ? Results.Ok(a) : Results.NotFound());

app.MapGet("/accounts/by-plate/{state}/{plate}", (string state, string plate) =>
    SyntheticData.AccountByPlate(state, plate) is { } a ? Results.Ok(a) : Results.NotFound());

app.MapGet("/dmv/vehicles/{state}/{plate}", (string state, string plate) =>
    SyntheticData.DmvOwner(state, plate) is { } o ? Results.Ok(o) : Results.NotFound());

// ── Payment gateway ──────────────────────────────────────────────────────────────────────────────────────────
app.MapPost("/gateway/charges", async (HttpContext ctx, ChargeBody body, ExternalState state, ChaosRegistry chaos, ILogger<Program> log) =>
{
    if (ctx.Request.Headers["Idempotency-Key"].FirstOrDefault() is not { Length: > 0 } key)
    {
        return Results.BadRequest(new { error = "Idempotency-Key header is required" });
    }

    var (charge, replayed) = state.Charge(key, body);
    var cfg = chaos.Get("gateway");
    if (!replayed && cfg.HangAfterCommitRate > 0 && Random.Shared.NextDouble() < cfg.HangAfterCommitRate)
    {
        // The money has moved, but the caller will never see this response (it times out first).
        Interlocked.Increment(ref chaos.Counters["gateway"].Hangs);
        log.LogWarning("Charge {Charge} committed for {Key}; hanging {Seconds}s before responding", charge.ChargeId, key, cfg.HangSeconds);
        await Task.Delay(TimeSpan.FromSeconds(cfg.HangSeconds), ctx.RequestAborted);
    }

    var payload = new { charge.ChargeId, charge.Approved, charge.DeclineCode, Replayed = replayed };
    return replayed ? Results.Ok(payload) : Results.Created($"/gateway/charges/{charge.ChargeId}", payload);
});

// ── Invoicing ────────────────────────────────────────────────────────────────────────────────────────────────
app.MapPost("/invoicing/invoices", (HttpContext ctx, InvoiceBody body, ExternalState state) =>
{
    var key = ctx.Request.Headers["Idempotency-Key"].FirstOrDefault() ?? body.IdempotencyKey;
    var (invoice, replayed) = state.Invoice(key, body);
    var payload = new { invoice.InvoiceId, Replayed = replayed };
    return replayed ? Results.Ok(payload) : Results.Created($"/invoicing/invoices/{invoice.InvoiceId}", payload);
});

// ── IOP Hub ──────────────────────────────────────────────────────────────────────────────────────────────────
app.MapPost("/iop/transactions", (IopBody body, ExternalState state, ChaosRegistry chaos) =>
{
    var (rec, replayed) = state.SubmitIop(body, chaos.Get("iop").DispositionDelaySeconds);
    return Results.Accepted($"/iop/transactions/{rec.SubmissionId}", new { rec.SubmissionId, Replayed = replayed });
});

app.MapGet("/iop/transactions/{submissionId}/disposition", (string submissionId, ExternalState state) =>
{
    if (!state.IopBySubmission.TryGetValue(submissionId, out var rec))
    {
        return Results.NotFound();
    }

    return rec.ReadyAt > DateTimeOffset.UtcNow
        ? Results.Ok(new { rec.SubmissionId, Status = "Pending", Reason = (string?)null })
        : Results.Ok(new { rec.SubmissionId, Status = rec.FinalStatus, rec.Reason });
});

// ── Fault injection ──────────────────────────────────────────────────────────────────────────────────────────
app.MapGet("/chaos", (ChaosRegistry chaos) => Results.Ok(new
{
    config = chaos.All.ToDictionary(kv => kv.Key, kv => new
    {
        kv.Value.ErrorRate,
        kv.Value.LatencyMs,
        kv.Value.OutageUntil,
        inOutage = kv.Value.InOutage,
        kv.Value.RateLimitPerSecond,
        kv.Value.HangAfterCommitRate,
        kv.Value.HangSeconds,
        kv.Value.DispositionDelaySeconds,
        kv.Value.FailAfterCommitRate,
    }),
    counters = chaos.Counters.ToDictionary(kv => kv.Key, kv => new
    {
        requests = Interlocked.Read(ref kv.Value.Requests),
        injectedErrors = Interlocked.Read(ref kv.Value.InjectedErrors),
        rateLimited = Interlocked.Read(ref kv.Value.RateLimited),
        outageRejections = Interlocked.Read(ref kv.Value.OutageRejections),
        hangs = Interlocked.Read(ref kv.Value.Hangs),
    }),
}));

app.MapGet("/chaos/{service}", (string service, ChaosRegistry chaos) =>
    ChaosRegistry.Services.Contains(service) ? Results.Ok(chaos.Get(service)) : Results.NotFound());

app.MapPut("/chaos/{service}", (string service, ChaosPatch patch, ChaosRegistry chaos, ILogger<Program> log) =>
{
    if (!ChaosRegistry.Services.Contains(service))
    {
        return Results.NotFound(new { error = $"unknown service; use one of {string.Join(", ", ChaosRegistry.Services)}" });
    }

    var updated = chaos.Apply(service, patch);
    log.LogWarning("Chaos for {Service} set to {Config}", service, updated);
    return Results.Ok(updated);
});

app.MapPost("/chaos/reset", (ChaosRegistry chaos) =>
{
    chaos.Reset();
    return Results.Ok(chaos.All);
});

// ── Admin: file generator, exports, stats, plate images ──────────────────────────────────────────────────────
app.MapPost("/admin/drop", (DropRequest req, FileStore files, ILogger<Program> log) =>
{
    try
    {
        var dropped = files.Drop(req);
        log.LogInformation("Dropped {Count} file(s): {Files}", dropped.Count, string.Join(", ", dropped));
        return Results.Ok(new { dropped });
    }
    catch (Exception ex) when (ex is ArgumentException or InvalidOperationException)
    {
        return Results.BadRequest(new { error = ex.Message });
    }
});

app.MapGet("/admin/files", (FileStore files) => Results.Ok(files.Summary()));
app.MapGet("/admin/stats", (ExternalState state) => Results.Ok(state.Stats()));
app.MapGet("/admin/export/charges", (ExternalState s) => Results.Ok(s.Charges.Values.Select(c => new { c.ChargeId, c.IdempotencyKey, c.AmountCents, c.Approved, c.Replays })));
app.MapGet("/admin/export/invoices", (ExternalState s) => Results.Ok(s.Invoices.Values.Select(i => new { i.InvoiceId, i.IdempotencyKey, i.AmountCents, i.Replays })));
app.MapGet("/admin/export/iop", (ExternalState s) => Results.Ok(s.IopByTxn.Values.Select(r => new { r.SubmissionId, r.TransactionId, r.FinalStatus, r.AmountCents, r.Replays })));

app.MapGet("/images/{imageRef}", (string imageRef) =>
    PlateImage.Decode(imageRef.Replace(".svg", string.Empty)) is { } p
        ? Results.Content(PlateImage.Svg(p.State, p.Plate), "image/svg+xml")
        : Results.NotFound());

app.MapGet("/admin/truth/{imageRef}", (string imageRef) =>
    PlateImage.Decode(imageRef) is { } p ? Results.Ok(new { plateState = p.State, plateNumber = p.Plate }) : Results.NotFound());

app.Run();
