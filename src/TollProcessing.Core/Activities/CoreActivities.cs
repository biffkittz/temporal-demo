using Microsoft.Extensions.Logging;
using Temporalio.Activities;
using Temporalio.Exceptions;
using TollProcessing.Core.Clients;
using TollProcessing.Core.Data;
using TollProcessing.Core.Models;

namespace TollProcessing.Core.Activities;

public sealed record PlateLookup(string PlateState, string PlateNumber);

/// <summary>Batch bookkeeping on <see cref="TaskQueues.Core"/> (cheap DB calls, kept off the heavy ingest queue).</summary>
public class BatchActivities(BatchRepository batches)
{
    [Activity("Batch.LoadStagedPage")]
    public Task<IReadOnlyList<TollTransaction>> LoadStagedPageAsync(LoadPageRequest request) =>
        batches.LoadPageAsync(request.BatchId, request.AfterSeq, request.Take, ActivityExecutionContext.Current.CancellationToken);

    [Activity("Batch.MarkStatus")]
    public Task MarkBatchStatusAsync(BatchStatusUpdate update) =>
        batches.SetStatusAsync(update.BatchId, update.Status, update.DispatchedCount, ActivityExecutionContext.Current.CancellationToken);
}

/// <summary>Accounts + DMV lookups. "Not found" is a normal (null) answer, never an exception.</summary>
public class LookupActivities(AccountsClient accounts, DmvClient dmv)
{
    [Activity("Accounts.LookupByTransponder")]
    public Task<AccountInfo?> LookupByTransponderAsync(string transponderId) =>
        accounts.FindByTransponderAsync(transponderId, ActivityExecutionContext.Current.CancellationToken);

    [Activity("Accounts.LookupByPlate")]
    public Task<AccountInfo?> LookupByPlateAsync(PlateLookup plate) =>
        accounts.FindByPlateAsync(plate.PlateState, plate.PlateNumber, ActivityExecutionContext.Current.CancellationToken);

    [Activity("Dmv.LookupOwner")]
    public Task<VehicleOwner?> LookupOwnerAsync(PlateLookup plate) =>
        dmv.FindOwnerAsync(plate.PlateState, plate.PlateNumber, ActivityExecutionContext.Current.CancellationToken);
}

/// <summary>Runs on <see cref="TaskQueues.Payments"/>, whose dispatch rate is capped server-side to the gateway's limit.</summary>
public class PaymentActivities(PaymentGatewayClient gateway, ILogger<PaymentActivities> logger)
{
    [Activity("Payments.Charge")]
    public async Task<ChargeResult> ChargeAsync(ChargeRequest request)
    {
        var ctx = ActivityExecutionContext.Current;
        var result = await gateway.ChargeAsync(request, ctx.CancellationToken);
        if (result.Replayed)
        {
            // This is the exact scenario that used to create duplicate payments: a retry after an ambiguous
            // failure (timeout after the gateway had already charged). The idempotency key makes it harmless.
            logger.LogWarning(
                "Gateway replayed charge {ChargeId} for {Key} on attempt {Attempt} - duplicate payment prevented",
                result.ChargeId,
                request.IdempotencyKey,
                ctx.Info.Attempt);
        }

        return result;
    }
}

public class InvoiceActivities(InvoicingClient invoicing)
{
    [Activity("Invoicing.SendInvoice")]
    public Task<InvoiceResult> SendInvoiceAsync(InvoiceRequest request) =>
        invoicing.SendAsync(request, ActivityExecutionContext.Current.CancellationToken);
}

/// <summary>Runs on <see cref="TaskQueues.Iop"/> so hub outages only ever consume IOP worker slots.</summary>
public class IopActivities(IopHubClient hub)
{
    [Activity("Iop.Submit")]
    public Task<IopSubmission> SubmitAsync(IopSubmitRequest request) =>
        hub.SubmitAsync(request, ActivityExecutionContext.Current.CancellationToken);

    /// <summary>
    /// "Polling via retries": one cheap check per attempt. While the disposition is pending we throw a
    /// BENIGN retryable failure; the retry policy (fixed interval, long ScheduleToClose) is the poll loop.
    /// Retries don't add history events, so a 14-day wait costs a handful of events instead of thousands.
    /// </summary>
    [Activity("Iop.GetDisposition")]
    public async Task<IopDisposition> GetDispositionAsync(string submissionId)
    {
        var disposition = await hub.GetDispositionAsync(submissionId, ActivityExecutionContext.Current.CancellationToken);
        if (string.Equals(disposition.Status, "Pending", StringComparison.OrdinalIgnoreCase))
        {
            throw new ApplicationFailureException(
                $"Disposition for {submissionId} still pending at home agency",
                ErrorTypes.DispositionPending,
                category: Temporalio.Api.Enums.V1.ApplicationErrorCategory.Benign);
        }

        return disposition;
    }
}

public class LedgerActivities(LedgerRepository ledger, DemoFaultClient faults, ILogger<LedgerActivities> logger)
{
    [Activity("Ledger.Post")]
    public async Task<LedgerPostingResult> PostAsync(LedgerPostingRequest request)
    {
        var ctx = ActivityExecutionContext.Current;
        var result = await ledger.PostAsync(request, ctx.Info.WorkflowId ?? "n/a", ctx.Info.WorkflowRunId ?? "n/a", ctx.CancellationToken);
        if (!result.Inserted)
        {
            logger.LogWarning(
                "Ledger already has {Txn} (attempt {Attempt}, post #{Posts}) - duplicate posting suppressed",
                request.Transaction.TransactionId,
                ctx.Info.Attempt,
                result.PostAttempts);
        }

        // DEMO-ONLY fault: simulate the process dying AFTER the DB commit but BEFORE Temporal hears about it.
        // The retry must not double-post (it won't: see LedgerRepository).
        var rate = await faults.GetLedgerFailAfterCommitRateAsync(ctx.CancellationToken);
        if (rate > 0 && Random.Shared.NextDouble() < rate)
        {
            throw new ApplicationFailureException("Injected fault: worker crashed after ledger commit", ErrorTypes.InjectedFault);
        }

        return result;
    }
}
