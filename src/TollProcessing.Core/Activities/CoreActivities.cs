using Microsoft.Extensions.Logging;
using Temporalio.Activities;
using Temporalio.Exceptions;
using TollProcessing.Core.Clients;
using TollProcessing.Core.Data;
using TollProcessing.Core.Models;

namespace TollProcessing.Core.Activities;

// Activities called by the batch and transaction workflows. Each class is registered by one worker role and runs on
// that role's task queue, so a slow or failing downstream system only ever ties up its own workers:
//   BatchActivities, LookupActivities, InvoiceActivities, LedgerActivities → core role, toll-core
//   PaymentActivities → payments role, toll-payments (rate-limited to the gateway contract)
//   IopActivities     → iop role, toll-iop (absorbs IOP Hub outages)
// HTTP calls go through ExternalHttp, the one place HTTP status codes become Temporal retry behavior:
//   404 on a lookup → null (a normal answer); 429/503 + Retry-After → retry after that delay (capped);
//   400/422 → non-retryable; anything else → retried with the activity's backoff.

/// <summary>Input for the plate lookups: a 2-letter state code and a plate number.</summary>
public sealed record PlateLookup(string PlateState, string PlateNumber);

/// <summary>Batch bookkeeping on <see cref="TaskQueues.Core"/> (cheap DB calls, kept off the heavy ingest queue).</summary>
public class BatchActivities(BatchRepository batches)
{
    /// <summary>
    /// Called by BatchFileWorkflow for each dispatch page: the staged transactions with seq greater than
    /// <c>AfterSeq</c>, in seq order, at most <c>Take</c> rows. Read-only, so a retry is harmless.
    /// </summary>
    [Activity("Batch.LoadStagedPage")]
    public Task<IReadOnlyList<TollTransaction>> LoadStagedPageAsync(LoadPageRequest request) =>
        batches.LoadPageAsync(request.BatchId, request.AfterSeq, request.Take, ActivityExecutionContext.Current.CancellationToken);

    /// <summary>
    /// Called by BatchFileWorkflow at the end (DISPATCHED, then ARCHIVED): updates toll.batch_files. It sets a fixed
    /// value, so running it twice has the same effect as once.
    /// </summary>
    [Activity("Batch.MarkStatus")]
    public Task MarkBatchStatusAsync(BatchStatusUpdate update) =>
        batches.SetStatusAsync(update.BatchId, update.Status, update.DispatchedCount, ActivityExecutionContext.Current.CancellationToken);
}

/// <summary>
/// Accounts + DMV lookups, on <see cref="TaskQueues.Core"/>. "Not found" is a normal (null) answer, never an
/// exception. All three are read-only, so retries are harmless.
/// </summary>
public class LookupActivities(AccountsClient accounts, DmvClient dmv)
{
    /// <summary>The customer account that owns a local tag (holder, autopay card token, address), or null.</summary>
    [Activity("Accounts.LookupByTransponder")]
    public Task<AccountInfo?> LookupByTransponderAsync(string transponderId) =>
        accounts.FindByTransponderAsync(transponderId, ActivityExecutionContext.Current.CancellationToken);

    /// <summary>The customer account this plate is registered on, or null.</summary>
    [Activity("Accounts.LookupByPlate")]
    public Task<AccountInfo?> LookupByPlateAsync(PlateLookup plate) =>
        accounts.FindByPlateAsync(plate.PlateState, plate.PlateNumber, ActivityExecutionContext.Current.CancellationToken);

    /// <summary>The DMV's registered owner (name, mailing address) for a toll-by-mail invoice, or null if unregistered.</summary>
    [Activity("Dmv.LookupOwner")]
    public Task<VehicleOwner?> LookupOwnerAsync(PlateLookup plate) =>
        dmv.FindOwnerAsync(plate.PlateState, plate.PlateNumber, ActivityExecutionContext.Current.CancellationToken);
}

/// <summary>Runs on <see cref="TaskQueues.Payments"/>, whose dispatch rate is capped server-side to the gateway's limit.</summary>
public class PaymentActivities(PaymentGatewayClient gateway, ILogger<PaymentActivities> logger)
{
    /// <summary>
    /// Charges the card on file: POST /charges with an <c>Idempotency-Key</c> header = the transaction ID.
    /// A decline comes back as <c>Approved = false</c> (a business answer, never retried). If the gateway already
    /// processed this key, because an earlier attempt timed out after the card was charged, it returns the ORIGINAL
    /// charge with <c>Replayed = true</c> instead of charging again.
    /// </summary>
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

/// <summary>Invoicing, on <see cref="TaskQueues.Core"/>.</summary>
public class InvoiceActivities(InvoicingClient invoicing)
{
    /// <summary>
    /// Asks the invoicing service to send the invoice (mail or email). Idempotency key = the transaction ID, so a
    /// retry never sends a second invoice. Returns the invoice ID.
    /// </summary>
    [Activity("Invoicing.SendInvoice")]
    public Task<InvoiceResult> SendInvoiceAsync(InvoiceRequest request) =>
        invoicing.SendAsync(request, ActivityExecutionContext.Current.CancellationToken);
}

/// <summary>Runs on <see cref="TaskQueues.Iop"/> so hub outages only ever consume IOP worker slots.</summary>
public class IopActivities(IopHubClient hub, ILogger<IopActivities> logger)
{
    /// <summary>
    /// Submits a read from another agency's tag to the IOP Hub, which forwards it to the tag's home agency. Returns
    /// a submission ID. The hub de-duplicates on our transaction ID, so a retry after a timeout is safe. During the
    /// hub's maintenance window it answers 503 + Retry-After, which becomes a capped retry delay.
    /// </summary>
    [Activity("Iop.Submit")]
    public Task<IopSubmission> SubmitAsync(IopSubmitRequest request) =>
        hub.SubmitAsync(request, ActivityExecutionContext.Current.CancellationToken);

    /// <summary>
    /// "Polling via retries": one cheap check per attempt. While the disposition is pending we throw a
    /// BENIGN retryable failure; the retry policy (fixed interval, long ScheduleToClose) is the poll loop.
    /// Retries don't add history events, so a 14-day wait costs a handful of events instead of thousands.
    /// The workflow calls it with two profiles: IopDisposition (poll every 15 min for up to 14 days) and
    /// IopFinalDispositionCheck (one answer after the deadline, where "pending" is final).
    /// Returns only "Accepted" or "Rejected": the workflow reads anything that isn't accepted as a rejection.
    /// </summary>
    [Activity("Iop.GetDisposition")]
    public async Task<IopDisposition> GetDispositionAsync(string submissionId)
    {
        var disposition = await hub.GetDispositionAsync(submissionId, ActivityExecutionContext.Current.CancellationToken);
        if (Is(disposition, "Pending"))
        {
            // Benign: an expected "not yet", kept out of error logs and failure metrics.
            throw new ApplicationFailureException(
                $"Disposition for {submissionId} still pending at home agency",
                ErrorTypes.DispositionPending,
                category: Temporalio.Api.Enums.V1.ApplicationErrorCategory.Benign);
        }

        if (Is(disposition, "Accepted") || Is(disposition, "Rejected"))
        {
            return disposition;
        }

        // Anything else ("InReview", "", a renamed field) is NOT an answer. Passing it on would make it a rejection,
        // which bills the plate owner for a toll the home agency may still pay. Fail closed instead: a retryable,
        // NON-benign failure, so polling carries on (and after the deadline the final check keeps asking) while error
        // logs and failure metrics get someone to look. Once the mapping is fixed and deployed, the next retry runs
        // the new code: no workflow needs a reset.
        var status = disposition.Status is null ? "(missing)" : $"\"{(disposition.Status.Length > 40 ? disposition.Status[..40] + "…" : disposition.Status)}\"";
        logger.LogError("IOP Hub sent an unrecognized disposition status {Status} for {SubmissionId}; not treated as an answer", status, submissionId);
        throw new ApplicationFailureException(
            $"IOP Hub sent an unrecognized disposition status {status} for {submissionId} (expected Pending, Accepted or Rejected); not treated as an answer",
            ErrorTypes.UnexpectedIopStatus);

        static bool Is(IopDisposition d, string status) => string.Equals(d.Status, status, StringComparison.OrdinalIgnoreCase);
    }
}

/// <summary>The ledger (our own Postgres database, toll schema), on <see cref="TaskQueues.Core"/>.</summary>
public class LedgerActivities(LedgerRepository ledger, DemoFaults faults, ILogger<LedgerActivities> logger)
{
    /// <summary>
    /// Records the transaction's final outcome and its double-entry ledger lines in ONE database transaction (see
    /// LedgerRepository). Exactly-once EFFECT on top of at-least-once execution: a repeated post finds the existing row
    /// (txn_id primary key, ON CONFLICT), only bumps post_attempts, and returns <c>Inserted = false</c>.
    /// </summary>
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
        // The retry must not double-post (it won't: see LedgerRepository). The rate is read from memory, kept current by
        // DemoFaultPoller, so nothing is called after the commit. It is always 0 unless DEMO_FAULTS=true.
        var rate = faults.LedgerFailAfterCommitRate;
        if (rate > 0 && Random.Shared.NextDouble() < rate)
        {
            throw new ApplicationFailureException("Injected fault: worker crashed after ledger commit", ErrorTypes.InjectedFault);
        }

        return result;
    }
}
