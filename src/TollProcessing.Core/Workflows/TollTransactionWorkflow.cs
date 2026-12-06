using System.Text.RegularExpressions;
using Microsoft.Extensions.Logging;
using Temporalio.Exceptions;
using RetryState = Temporalio.Api.Enums.V1.RetryState;
using Temporalio.Workflows;
using TollProcessing.Core.Activities;
using TollProcessing.Core.Models;

namespace TollProcessing.Core.Workflows;

/// <summary>
/// The durable business process for ONE toll transaction:
/// classify → resolve who pays → charge card or invoice (or submit via IOP Hub) → post to the ledger.
///
/// Why one workflow per transaction: each transaction gets its own durable state machine and complete audit
/// trail (event history + TollStatus search attribute), independent retries, and can wait as long as it
/// needs (IOP maintenance, human review) without holding anything else up.
///
/// Human-in-the-loop: low-confidence plate reads wait on a validated <c>SubmitPlateReview</c> Update OR a
/// review-SLA timer, whichever comes first.
/// </summary>
[Workflow]
public partial class TollTransactionWorkflow
{
    /// <summary>Patch IDs: one constant per behaviour change, never reused. See docs/versioning.md for the lifecycle.</summary>
    public static class Patches
    {
        public const string IopRejectedBillPlateOwner = "iop-rejected-bill-plate-owner";
        public const string IopDeadlineFinalCheck = "iop-deadline-final-check";
    }

    private readonly TollTransactionInput input;
    private readonly TxnKind kind;
    private readonly List<TimelineEntry> timeline = [];
    private string status = TxnStatuses.Received;
    private DateTime? reviewDeadline;
    private PlateReviewDecision? review;
    private PlateReviewResult? reviewResult;

    // workflow's input is set before any handler can run
    [WorkflowInit]
    public TollTransactionWorkflow(TollTransactionInput input)
    {
        this.input = input;
        kind = TxnClassifier.Classify(input.Transaction);
    }

    private TollTransaction Txn => input.Transaction;

    private ProcessingPolicy Policy => input.Policy;

    [WorkflowRun]
    public async Task<TransactionOutcome> RunAsync(TollTransactionInput input)
    {
        Note($"{kind} transaction received from {Txn.PlazaId} lane {Txn.Lane}, ${Txn.AmountCents / 100m:0.00}");

        var outcome = kind switch
        {
            TxnKind.LocalTransponder => await ProcessLocalTransponderAsync(),
            TxnKind.InteropTransponder => await ProcessInteropAsync(),
            _ => await ProcessPlateAsync(), // plate only
        };

        // Never complete with an Update handler still in flight (it would be abandoned mid-way).
        await Workflow.WaitConditionAsync(() => Workflow.AllHandlersFinished);
        return outcome;
    }

    [WorkflowQuery]
    public TransactionView GetView() => new(Txn, kind, status, reviewDeadline, review, timeline.ToList());

    /// <summary>
    /// Validators run before anything is written to history: a rejected Update leaves no trace and costs
    /// nothing, so late or malformed reviews are turned away cleanly.
    /// </summary>
    [WorkflowUpdateValidator(nameof(SubmitPlateReviewAsync))]
    public void ValidateSubmitPlateReview(PlateReviewDecision decision)
    {
        if (status != TxnStatuses.AwaitingPlateReview || review is not null)
        {
            throw new InvalidOperationException($"Transaction {Txn.TransactionId} is not awaiting plate review (status: {status}).");
        }

        if (string.IsNullOrWhiteSpace(decision.ReviewerId))
        {
            throw new ArgumentException("ReviewerId is required for the audit trail.");
        }

        if (decision.Readable)
        {
            if (decision.PlateNumber is null || !PlatePattern().IsMatch(decision.PlateNumber))
            {
                throw new ArgumentException("Plate number must be 2-8 uppercase letters/digits.");
            }

            if (decision.PlateState is null || !StatePattern().IsMatch(decision.PlateState))
            {
                throw new ArgumentException("Plate state must be a 2-letter code.");
            }
        }
    }

    /// <summary>Human-in-the-loop entry point. Returns once the workflow has acted on the decision.</summary>
    [WorkflowUpdate]
    public async Task<PlateReviewResult> SubmitPlateReviewAsync(PlateReviewDecision decision)
    {
        review = decision;
        Note(decision.Readable
            ? $"Reviewer {decision.ReviewerId} read plate as {decision.PlateState}-{decision.PlateNumber}"
            : $"Reviewer {decision.ReviewerId} marked the plate unreadable");
        await Workflow.WaitConditionAsync(() => reviewResult is not null);
        return reviewResult!;
    }

    private async Task<TransactionOutcome> ProcessLocalTransponderAsync()
    {
        SetStatus(TxnStatuses.AccountLookup, $"Looking up account for transponder {Txn.TransponderId}");
        var account = await Workflow.ExecuteActivityAsync(
            (LookupActivities a) => a.LookupByTransponderAsync(Txn.TransponderId!),
            ActivityProfiles.Lookup($"Account for tag {Txn.TransponderId}"));

        if (account is null)
        {
            Note("Transponder is not linked to an active account; falling back to the plate image");
            return await ProcessPlateAsync();
        }

        return await CollectFromAccountAsync(account, "transponder");
    }

    private async Task<TransactionOutcome> ProcessInteropAsync()
    {
        SetStatus(TxnStatuses.IopSubmitting, $"Submitting to IOP Hub for home agency {Txn.TransponderAgency}");
        var submission = await Workflow.ExecuteActivityAsync(
            (IopActivities a) => a.SubmitAsync(new IopSubmitRequest(Txn.TransactionId, Txn.TransponderAgency!, Txn.TransponderId!, Txn.PlazaId, Txn.OccurredAt, Txn.AmountCents)),
            ActivityProfiles.IopSubmit(Policy, $"Submit to IOP Hub ({Txn.TransponderAgency})"));

        SetStatus(TxnStatuses.AwaitingIopDisposition, $"IOP submission {submission.SubmissionId} awaiting home-agency disposition");
        IopDisposition disposition;
        try
        {
            disposition = await Workflow.ExecuteActivityAsync(
                (IopActivities a) => a.GetDispositionAsync(submission.SubmissionId),
                ActivityProfiles.IopDisposition(Policy, $"Poll disposition {submission.SubmissionId}"));
        }
        catch (ActivityFailureException ex) when (ex.RetryState == RetryState.Timeout || ex.InnerException is TimeoutFailureException)
        {
            // The ScheduleToClose deadline ran out. The server reports that as RetryState=Timeout in two shapes:
            //  • ActivityTaskFailed wrapping the LAST attempt's failure (e.g. DispositionPending) when the next retry
            //    would start past the deadline - the usual case, and NOT a TimeoutFailureException;
            //  • ActivityTaskTimedOut(ScheduleToClose) when the deadline passes while an attempt is still running.
            // The TimeoutFailureException test keeps this filter a superset of the pre-fix one, so executions that
            // already took this branch replay identically.
            var lateDisposition = await DispositionAfterDeadlineAsync(submission, ex);
            if (lateDisposition is null)
            {
                return await WriteOffAsync($"No disposition from home agency {Txn.TransponderAgency} within {Policy.IopDispositionDeadline}; referred to settlement review");
            }

            disposition = lateDisposition;
        }

        if (disposition.Accepted)
        {
            return await PostToLedgerAsync(
                TxnOutcome.IopReceivable,
                $"IOP:{Txn.TransponderAgency}",
                submission.SubmissionId,
                $"Accepted by home agency {Txn.TransponderAgency}; receivable settles via IOP clearing",
                TxnStatuses.IopAccepted);
        }

        // ── v2 change, guarded by a patch ──────────────────────────────────────────────────────────────────
        // v1 wrote rejected IOP reads off (revenue leakage). v2 bills the vehicle's registered owner from the
        // plate image instead. Workflows that already passed this point under v1 replay the old branch
        // (Patched() returns false when the marker is absent from history); new executions take the new one.
        // Lifecycle: deploy with Patched → once no v1 executions remain, switch to DeprecatePatch → remove.
        if (Workflow.Patched(Patches.IopRejectedBillPlateOwner) && Txn.PlateNumber is not null)
        {
            Note($"Home agency {Txn.TransponderAgency} rejected the read ({disposition.Reason}); billing the plate owner instead");
            return await ProcessPlateAsync();
        }

        return await WriteOffAsync($"Home agency {Txn.TransponderAgency} rejected the read: {disposition.Reason}");
    }

    /// <summary>
    /// Decides what an expired IOP disposition deadline means. Returns the disposition if one can still be
    /// obtained, or null when the deadline stands (the caller writes off for settlement review).
    /// </summary>
    private async Task<IopDisposition?> DispositionAfterDeadlineAsync(IopSubmission submission, ActivityFailureException expired)
    {
        // Business outcome: the hub answered on the final poll and the home agency still hadn't decided.
        if (expired.InnerException is ApplicationFailureException { ErrorType: ErrorTypes.DispositionPending })
        {
            return null;
        }

        // Technical failure: the hub could not be ASKED when the deadline hit - a maintenance 503 or 5xx on the last
        // poll (Retry-After is capped at the poll interval, so polling still runs to the deadline), or a hung poll. An outage
        // is not an answer. Same rule as payments: retry technical failures until the dependency recovers; only a
        // business answer drives a business outcome. So ask once more when the hub is back.
        // Patched: before this change, the hanging-poll shape was written off straight away. Those executions must
        // replay that way (no marker → false); everything that reaches this point from now on gets the final check.
        if (!Workflow.Patched(Patches.IopDeadlineFinalCheck))
        {
            return null;
        }

        var lastFailure = expired.InnerException is ApplicationFailureException app ? app.ErrorType : expired.InnerException?.GetType().Name;
        Note($"Disposition deadline reached while the IOP Hub was unreachable ({lastFailure}); final check once it is reachable");
        try
        {
            return await Workflow.ExecuteActivityAsync(
                (IopActivities a) => a.GetDispositionAsync(submission.SubmissionId),
                ActivityProfiles.IopFinalDispositionCheck(Policy, $"Final disposition check {submission.SubmissionId}"));
        }
        catch (ActivityFailureException ex) when (ex.InnerException is ApplicationFailureException { ErrorType: ErrorTypes.DispositionPending })
        {
            Note($"IOP Hub reachable again; home agency {Txn.TransponderAgency} still has not decided");
            return null;
        }
    }

    private async Task<TransactionOutcome> ProcessPlateAsync()
    {
        var plate = Txn.PlateNumber;
        var state = Txn.PlateState;
        if (plate is null || state is null)
        {
            return await WriteOffAsync("No usable plate read to bill against");
        }

        if ((Txn.PlateConfidence ?? 0) < Policy.PlateReviewConfidenceThreshold)
        {
            reviewDeadline = Workflow.UtcNow + Policy.PlateReviewTimeout;
            SetStatus(
                TxnStatuses.AwaitingPlateReview,
                $"OCR read {state}-{plate} at {(Txn.PlateConfidence ?? 0) * 100:0}% confidence (< {Policy.PlateReviewConfidenceThreshold * 100:0}%); awaiting human review until {reviewDeadline:u}");

            // Durable timer + condition: survives worker restarts/deploys; costs nothing while waiting.
            var reviewed = await Workflow.WaitConditionAsync(() => review is not null, Policy.PlateReviewTimeout);
            if (!reviewed)
            {
                return await WriteOffAsync($"Plate review SLA of {Policy.PlateReviewTimeout} expired without a decision");
            }

            if (!review!.Readable)
            {
                return await WriteOffAsync($"Reviewer {review.ReviewerId} marked the plate unreadable");
            }

            plate = review.PlateNumber!;
            state = review.PlateState!;
        }

        var lookup = new PlateLookup(state, plate);
        SetStatus(TxnStatuses.AccountLookup, $"Looking up account by plate {state}-{plate}");
        var account = await Workflow.ExecuteActivityAsync(
            (LookupActivities a) => a.LookupByPlateAsync(lookup),
            ActivityProfiles.Lookup($"Account for plate {state}-{plate}"));
        if (account is not null)
        {
            ResolveReview($"Matched to account {account.AccountId}", account.AccountId);
            return await CollectFromAccountAsync(account, "plate match");
        }

        SetStatus(TxnStatuses.DmvLookup, $"No account for {state}-{plate}; requesting registered owner from DMV");
        var owner = await Workflow.ExecuteActivityAsync(
            (LookupActivities a) => a.LookupOwnerAsync(lookup),
            ActivityProfiles.Lookup($"DMV owner of {state}-{plate}"));
        if (owner is null)
        {
            return await WriteOffAsync($"No DMV registration found for {state}-{plate}");
        }

        ResolveReview($"Registered owner found via DMV ({owner.OwnerName}); toll-by-mail invoice", $"DMV:{state}-{plate}");
        return await InvoiceAsync(null, $"DMV:{state}-{plate}", owner.OwnerName, owner.MailingAddress, null, "Toll-by-mail invoice to DMV registered owner");
    }

    private async Task<TransactionOutcome> CollectFromAccountAsync(AccountInfo account, string via)
    {
        Workflow.UpsertTypedSearchAttributes(TollSearchAttributes.AccountId.ValueSet(account.AccountId));

        if (account.AutopayEnabled && account.PaymentToken is not null)
        {
            SetStatus(TxnStatuses.Charging, $"Charging card on file for {account.AccountId} (matched by {via})");

            // Idempotency key = transaction id. Any retry (timeout, crash, redeploy) is the SAME charge.
            var charge = await Workflow.ExecuteActivityAsync(
                (PaymentActivities a) => a.ChargeAsync(new ChargeRequest(
                    Txn.TransactionId, account.AccountId, account.PaymentToken, Txn.AmountCents, $"Toll {Txn.PlazaId} {Txn.OccurredAt:yyyy-MM-dd HH:mm}")),
                ActivityProfiles.Payment($"Charge ${Txn.AmountCents / 100m:0.00} to {account.AccountId}"));

            if (charge.Approved)
            {
                if (charge.Replayed)
                {
                    Note($"Gateway returned the ORIGINAL charge {charge.ChargeId} for this idempotency key - duplicate charge prevented");
                }

                return await PostToLedgerAsync(TxnOutcome.Paid, account.AccountId, charge.ChargeId, $"Card charged ({via})", TxnStatuses.Paid);
            }

            Note($"Card declined ({charge.DeclineCode}); falling back to invoice");
        }

        return await InvoiceAsync(account.AccountId, account.AccountId, account.HolderName, account.MailingAddress, account.Email, $"Invoice to account holder ({via})");
    }

    private async Task<TransactionOutcome> InvoiceAsync(string? accountId, string accountRef, string billTo, string address, string? email, string detail)
    {
        SetStatus(TxnStatuses.Invoicing, $"Sending invoice to {billTo}");
        var invoice = await Workflow.ExecuteActivityAsync(
            (InvoiceActivities a) => a.SendInvoiceAsync(new InvoiceRequest(
                Txn.TransactionId, Txn.TransactionId, accountId, billTo, address, email, Txn.AmountCents, $"Toll {Txn.PlazaId} {Txn.OccurredAt:yyyy-MM-dd HH:mm}")),
            ActivityProfiles.Invoice($"Invoice ${Txn.AmountCents / 100m:0.00} to {accountRef}"));

        return await PostToLedgerAsync(TxnOutcome.Invoiced, accountRef, invoice.InvoiceId, detail, TxnStatuses.Invoiced);
    }

    private Task<TransactionOutcome> WriteOffAsync(string reason)
    {
        ResolveReview($"Written off: {reason}", null);
        var reference = Txn.PlateNumber is not null ? $"UNBILLED:{Txn.PlateState}-{Txn.PlateNumber}" : $"UNBILLED:{Txn.TransponderId}";
        return PostToLedgerAsync(TxnOutcome.WrittenOff, reference, null, reason, TxnStatuses.WrittenOff);
    }

    private async Task<TransactionOutcome> PostToLedgerAsync(TxnOutcome outcome, string accountRef, string? externalRef, string detail, string finalStatus)
    {
        SetStatus(TxnStatuses.PostingLedger, $"Posting {outcome} to ledger");
        var posting = new LedgerPostingRequest(Txn, kind, outcome, accountRef, externalRef, detail, review?.ReviewerId);
        await Workflow.ExecuteActivityAsync(
            (LedgerActivities a) => a.PostAsync(posting),
            ActivityProfiles.Ledger($"Ledger: {outcome} for {accountRef}"));
        SetStatus(finalStatus, detail);
        return new TransactionOutcome(Txn.TransactionId, outcome, accountRef, externalRef, detail);
    }

    /// <summary>Completes a pending reviewer Update with what we decided (no-op if there was no review).</summary>
    private void ResolveReview(string resolution, string? matchedTo)
    {
        if (review is not null && reviewResult is null)
        {
            reviewResult = new PlateReviewResult(Txn.TransactionId, resolution, matchedTo);
        }
    }

    private void SetStatus(string newStatus, string note)
    {
        status = newStatus;
        Note(note);
        Workflow.UpsertTypedSearchAttributes(TollSearchAttributes.TollStatus.ValueSet(newStatus));
    }

    private void Note(string note)
    {
        timeline.Add(new TimelineEntry(Workflow.UtcNow, status, note));
        Workflow.Logger.LogInformation("[{TxnId}] {Status}: {Note}", Txn.TransactionId, status, note);
    }

    [GeneratedRegex("^[A-Z0-9]{2,8}$")]
    private static partial Regex PlatePattern();

    [GeneratedRegex("^[A-Z]{2}$")]
    private static partial Regex StatePattern();
}
