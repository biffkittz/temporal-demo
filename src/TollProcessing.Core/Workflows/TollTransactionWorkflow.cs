using System.Text.RegularExpressions;
using Microsoft.Extensions.Logging;
using Temporalio.Exceptions;
using RetryState = Temporalio.Api.Enums.V1.RetryState;
using Temporalio.Workflows;
using TollProcessing.Core.Activities;
using TollProcessing.Core.Models;

namespace TollProcessing.Core.Workflows;

/// <summary>
/// STEP 3 of the pipeline: the durable business process for ONE toll transaction:
/// classify → resolve who pays → charge card or invoice (or submit via IOP Hub) → post to the ledger.
///
/// Paths (activity names in brackets; each runs on the workers of its own task queue):
/// <list type="bullet">
/// <item>LOCAL TAG: [Accounts.LookupByTransponder] → autopay: [Payments.Charge]; no autopay or declined:
///       [Invoicing.SendInvoice] → [Ledger.Post]. A tag with no active account falls back to the plate path.</item>
/// <item>ANOTHER AGENCY'S TAG (IOP): [Iop.Submit] → [Iop.GetDisposition], which polls for up to 14 days →
///       accepted: [Ledger.Post] as a receivable from that agency. Rejected: bill the plate owner (v2, patched),
///       or write off.</item>
/// <item>PLATE ONLY: a low-confidence OCR read first waits for a human review (Update) or the 48-hour SLA timer →
///       [Accounts.LookupByPlate] → found: charge or invoice as above. Not found: [Dmv.LookupOwner] → toll-by-mail
///       invoice, or write off.</item>
/// </list>
/// Every path ends in exactly one [Ledger.Post], with outcome Paid, Invoiced, IopReceivable or WrittenOff.
///
/// How to read the code: <c>Workflow.ExecuteActivityAsync</c> asks Temporal to run an activity. The request and its
/// result are recorded in this workflow's event history, and a worker polling that activity's task queue does the
/// actual I/O. If this workflow's worker dies, another worker replays the history: completed activities hand back
/// their recorded results and are NOT called again. Timeouts and retry policies come from <see cref="ActivityProfiles"/>.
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
        /// <summary>v2: when the home agency rejects an IOP read, bill the plate owner instead of writing the toll off.</summary>
        public const string IopRejectedBillPlateOwner = "iop-rejected-bill-plate-owner";

        /// <summary>If the IOP deadline passes while the hub is unreachable, ask once more when it is back instead of writing off.</summary>
        public const string IopDeadlineFinalCheck = "iop-deadline-final-check";
    }

    // ── Workflow state ──────────────────────────────────────────────────────────────────────────────────────
    // Plain fields in memory. Nothing is saved separately: after a crash, replaying the history rebuilds them.
    // The GetView query reads them; the Update handler writes `review`.
    private readonly TollTransactionInput input;
    private readonly TxnKind kind;
    private readonly List<TimelineEntry> timeline = [];
    private string status = TxnStatuses.Received;
    private DateTime? reviewDeadline;
    private PlateReviewDecision? review;
    private PlateReviewResult? reviewResult;

    // workflow's input is set before any handler can run
    [WorkflowInit]
    public TollTransactionWorkflow(TollTransactionInput input) // pass in object for future extensibility w/o breaking signature
    {
        this.input = input;
        kind = TxnClassifier.Classify(input.Transaction); // plate/local/interop (pure code: no tag → plate; our agency's tag → local; else interop)
    }

    private TollTransaction Txn => input.Transaction;

    /// <summary>The camera read a full plate (state and number): someone can be billed from it.</summary>
    private bool HasPlate => Txn.PlateNumber is not null && Txn.PlateState is not null;

    /// <summary>Business knobs (deadlines, thresholds) arrive as INPUT, never read from config here, so replay is deterministic.</summary>
    private ProcessingPolicy Policy => input.Policy;

    [WorkflowRun]
    public async Task<TransactionOutcome> RunAsync(TollTransactionInput input)
    {
        Note($"{kind} transaction received from {Txn.PlazaId} lane {Txn.Lane}, ${Txn.AmountCents / 100m:0.00}");

        // Route by kind. Each branch returns the final outcome after posting it to the ledger.
        var outcome = kind switch
        {
            TxnKind.LocalTransponder => await ProcessLocalTransponderAsync(),
            TxnKind.InteropTransponder => await ProcessInteropAsync(), // interesting path: IOP Hub + home agency may reject the read, so we fall back to the plate image
            _ => await ProcessPlateAsync(), // plate only
        };

        // Never complete with an Update handler still in flight (it would be abandoned mid-way).
        await Workflow.WaitConditionAsync(() => Workflow.AllHandlersFinished);
        return outcome;
    }

    /// <summary>
    /// Query: the transaction, its kind, current status, review deadline and full timeline (the notes, which may
    /// name a plate or owner: queries go through the payload codec, logs don't). Read-only; never recorded in history.
    /// </summary>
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

    /// <summary>
    /// Human-in-the-loop entry point, called by the ops console when a reviewer submits a plate read. Storing the
    /// decision wakes the wait in <see cref="ProcessPlateAsync"/>; the handler then waits until the main flow has acted
    /// on it, so the reviewer gets the real result (matched account, invoice or write-off). Returns once the workflow
    /// has acted on the decision.
    /// </summary>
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

    /// <summary>LOCAL TAG (issued by this authority): find the account behind the tag, then charge or invoice it.</summary>
    private async Task<TransactionOutcome> ProcessLocalTransponderAsync()
    {
        SetStatus(TxnStatuses.AccountLookup, $"Looking up account for transponder {Txn.TransponderId}");

        // ── Activity: Accounts.LookupByTransponder (task queue toll-core) ─────────────────────────────────────
        // Asks the accounts service which account owns this tag. Returns the account (holder, autopay card token,
        // mailing address), or null: "not found" (HTTP 404) is a normal answer, not a failure.
        var account = await Workflow.ExecuteActivityAsync(
            (LookupActivities a) => a.LookupByTransponderAsync(Txn.TransponderId!),
            ActivityProfiles.Lookup("Account lookup by tag"));

        if (account is null)
        {
            Note("Transponder is not linked to an active account; falling back to the plate image");
            return await ProcessPlateAsync();
        }

        return await CollectFromAccountAsync(account, "transponder");
    }

    /// <summary>
    /// ANOTHER AGENCY'S TAG (interoperability): we can't charge it directly. Send the read to the IOP Hub, which
    /// forwards it to the tag's home agency, then wait (up to 14 days) for that agency to accept or reject it.
    /// </summary>
    private async Task<TransactionOutcome> ProcessInteropAsync()
    {
        SetStatus(TxnStatuses.IopSubmitting, $"Submitting to IOP Hub for home agency {Txn.TransponderAgency}");

        // ── Activity: Iop.Submit (task queue toll-iop) ─────────────────────────────────────────────────────────
        // Interacts with the IOP Hub: sends the read and returns a submission ID, used by every later check. The hub
        // de-duplicates on our transaction ID, so a retry after a timeout can't submit twice. During the hub's
        // 8-hour maintenance window it answers 503 + Retry-After; ExternalHttp turns that into a retry delay capped
        // at IopMaxRetryInterval, so recovery is noticed within that interval.
        var submission = await Workflow.ExecuteActivityAsync(
            (IopActivities a) => a.SubmitAsync(new IopSubmitRequest(Txn.TransactionId, Txn.TransponderAgency!, Txn.TransponderId!, Txn.PlazaId, Txn.OccurredAt, Txn.AmountCents)),
            ActivityProfiles.IopSubmit(Policy, $"Submit to IOP Hub ({Txn.TransponderAgency})")); // IopMaxRetryInterval 10 minutes

        SetStatus(TxnStatuses.AwaitingIopDisposition, $"IOP submission {submission.SubmissionId} awaiting home-agency disposition");
        IopDisposition disposition;
        try
        {
            // ── Activity: Iop.GetDisposition (task queue toll-iop): "retry as poll" ────────────────────────────
            // Asks the hub whether the home agency has decided. The activity polls for the disposition every 15 mins,
            // throwing a retryable (Benign) DispositionPending error while it remains pending: the retry policy IS the
            // poll loop (fixed interval IopDispositionPollInterval, until ScheduleToClose = IopDispositionDeadline,
            // 14 days). Retries add no history events. Returns Accepted, or Rejected with a reason.
            disposition = await Workflow.ExecuteActivityAsync(
                (IopActivities a) => a.GetDispositionAsync(submission.SubmissionId),
                ActivityProfiles.IopDisposition(Policy, $"Poll disposition {submission.SubmissionId}"));
        }
        catch (ActivityFailureException ex) when (ex.RetryState == RetryState.Timeout || ex.InnerException is TimeoutFailureException)
        {
            // ── The 14-day deadline expired without an answer ──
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

        // Iop.GetDisposition returns only Accepted or Rejected (any other status fails and is retried), so "not
        // accepted" below really means the home agency rejected the read.
        if (disposition.Accepted)
        {
            // Accepted: the home agency pays through IOP clearing. Record a receivable against that agency.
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
        if (Workflow.Patched(Patches.IopRejectedBillPlateOwner) && HasPlate)
        {
            Note($"Home agency {Txn.TransponderAgency} rejected the read ({disposition.Reason}); billing the plate owner instead");
            return await ProcessPlateAsync();
        }

        // v1 behavior (and v2 when there is no plate to bill): write the toll off with the agency's reason.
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
        // business answer drives a business outcome. So ask once more when the hub is back. The same goes for a last
        // poll that got a status we don't recognize (UnexpectedIopStatus): that is not an answer either.
        // Patched: before this change, the hanging-poll shape was written off straight away. Those executions must
        // replay that way (no marker → false); everything that reaches this point from now on gets the final check.
        if (!Workflow.Patched(Patches.IopDeadlineFinalCheck))
        {
            return null;
        }

        var lastFailure = expired.InnerException is ApplicationFailureException app ? app.ErrorType : expired.InnerException?.GetType().Name;
        Note($"Disposition deadline reached without a usable answer from the IOP Hub ({lastFailure}); final check until it gives one");
        try
        {
            // ── Activity: Iop.GetDisposition again, with a different profile (IopFinalDispositionCheck) ──────────
            // Same activity as before, but no deadline this time: it only waits until the hub is reachable (technical
            // failures retry until the hub answers). If it is still pending once reachable, that answer is final:
            // DispositionPending is non-retryable in this profile, so the catch below returns null (write off).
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

    /// <summary>
    /// PLATE ONLY (no tag), or a fallback from the other paths: bill the vehicle's owner from the camera's plate read.
    /// A low-confidence OCR read first waits for a human reviewer, or for the review SLA to expire.
    /// </summary>
    private async Task<TransactionOutcome> ProcessPlateAsync()
    {
        var plate = Txn.PlateNumber;
        var state = Txn.PlateState;
        if (plate is null || state is null)
        {
            // No usable plate read: there is no one to bill. Write off with the reason.
            return await WriteOffAsync("No usable plate read to bill against");
        }

        // ── Human in the loop: low OCR confidence → wait for a reviewer ────────────────────────────────────────
        if ((Txn.PlateConfidence ?? 0) < Policy.PlateReviewConfidenceThreshold)
        {
            reviewDeadline = Workflow.UtcNow + Policy.PlateReviewTimeout;
            SetStatus(
                TxnStatuses.AwaitingPlateReview,
                $"OCR read {state}-{plate} at {(Txn.PlateConfidence ?? 0) * 100:0}% confidence (< {Policy.PlateReviewConfidenceThreshold * 100:0}%); awaiting human review until {reviewDeadline:u}");

            // Durable timer + condition: survives worker restarts/deploys; costs nothing while waiting.
            // Waits until a reviewer's SubmitPlateReview Update sets `review`, or PlateReviewTimeout (48 h) passes,
            // whichever comes first. The timer lives in the Temporal Service, so no thread or worker is held.
            // Returns false on timeout.
            var reviewed = await Workflow.WaitConditionAsync(() => review is not null, Policy.PlateReviewTimeout);
            if (!reviewed)
            {
                return await WriteOffAsync($"Plate review SLA of {Policy.PlateReviewTimeout} expired without a decision");
            }

            if (!review!.Readable)
            {
                return await WriteOffAsync($"Reviewer {review.ReviewerId} marked the plate unreadable");
            }

            // The reviewer's corrected read replaces the OCR read.
            plate = review.PlateNumber!;
            state = review.PlateState!;
        }

        var lookup = new PlateLookup(state, plate);
        SetStatus(TxnStatuses.AccountLookup, $"Looking up account by plate {state}-{plate}");

        // ── Activity: Accounts.LookupByPlate (task queue toll-core) ──────────────────────────────────────────
        // Is this plate registered on one of our customer accounts? Returns the account, or null (HTTP 404).
        var account = await Workflow.ExecuteActivityAsync(
            (LookupActivities a) => a.LookupByPlateAsync(lookup),
            ActivityProfiles.Lookup($"Account lookup by plate ({state})"));
        if (account is not null)
        {
            ResolveReview($"Matched to account {account.AccountId}", account.AccountId); // tells a waiting reviewer the result
            return await CollectFromAccountAsync(account, "plate match");
        }

        SetStatus(TxnStatuses.DmvLookup, $"No account for {state}-{plate}; requesting registered owner from DMV");

        // ── Activity: Dmv.LookupOwner (task queue toll-core) ─────────────────────────────────────────────────
        // No account: ask the DMV for the registered owner's name and mailing address, for a toll-by-mail invoice.
        // Returns null if the plate isn't registered.
        var owner = await Workflow.ExecuteActivityAsync(
            (LookupActivities a) => a.LookupOwnerAsync(lookup),
            ActivityProfiles.Lookup($"DMV owner lookup ({state})"));
        if (owner is null)
        {
            // Recorded against the plate we looked up: the reviewer's corrected read when there was a review.
            return await WriteOffAsync($"No DMV registration found for {state}-{plate}", $"{state}-{plate}");
        }

        ResolveReview($"Registered owner found via DMV ({owner.OwnerName}); toll-by-mail invoice", $"DMV:{state}-{plate}");
        return await InvoiceAsync(null, $"DMV:{state}-{plate}", owner.OwnerName, owner.MailingAddress, null, "Toll-by-mail invoice to DMV registered owner");
    }

    /// <summary>
    /// We know the account: charge its card on file if autopay is on. With no autopay, or if the card is declined,
    /// invoice the account holder instead.
    /// </summary>
    private async Task<TransactionOutcome> CollectFromAccountAsync(AccountInfo account, string via)
    {
        // Search attribute: find all of an account's transactions in the UI. An opaque account ID, never PII.
        Workflow.UpsertTypedSearchAttributes(TollSearchAttributes.AccountId.ValueSet(account.AccountId));

        if (account.AutopayEnabled && account.PaymentToken is not null)
        {
            SetStatus(TxnStatuses.Charging, $"Charging card on file for {account.AccountId} (matched by {via})");

            // ── Activity: Payments.Charge (task queue toll-payments) ──────────────────────────────────────────
            // Charges the card on file through the payment gateway.
            // Idempotency key = transaction id. Any retry (timeout, crash, redeploy) is the SAME charge: the gateway
            // returns the original result (Replayed = true) instead of charging twice.
            // The toll-payments queue is rate-limited server-side below the gateway's contract, so a backlog drains
            // at a safe rate. Retries never give up (no MaximumAttempts): we must know whether the card was charged.
            // A decline is a normal answer (Approved = false), not a failure, so it is never retried.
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

            // Declined: fall through to invoicing.
            Note($"Card declined ({charge.DeclineCode}); falling back to invoice");
        }

        return await InvoiceAsync(account.AccountId, account.AccountId, account.HolderName, account.MailingAddress, account.Email, $"Invoice to account holder ({via})");
    }

    /// <summary>Send an invoice (to an account holder, or toll-by-mail to the DMV owner), then post it to the ledger.</summary>
    private async Task<TransactionOutcome> InvoiceAsync(string? accountId, string accountRef, string billTo, string address, string? email, string detail)
    {
        SetStatus(TxnStatuses.Invoicing, $"Sending invoice to {billTo}");

        // ── Activity: Invoicing.SendInvoice (task queue toll-core) ──────────────────────────────────────────
        // Asks the invoicing service to mail or email the invoice. Idempotency key = transaction ID, so a retry never
        // sends a second invoice. Returns the invoice ID, which the ledger records as the external reference.
        var invoice = await Workflow.ExecuteActivityAsync(
            (InvoiceActivities a) => a.SendInvoiceAsync(new InvoiceRequest(
                Txn.TransactionId, Txn.TransactionId, accountId, billTo, address, email, Txn.AmountCents, $"Toll {Txn.PlazaId} {Txn.OccurredAt:yyyy-MM-dd HH:mm}")),
            ActivityProfiles.Invoice($"Invoice ${Txn.AmountCents / 100m:0.00} to {accountId ?? "DMV registered owner"}"));

        return await PostToLedgerAsync(TxnOutcome.Invoiced, accountRef, invoice.InvoiceId, detail, TxnStatuses.Invoiced);
    }

    /// <summary>
    /// Nobody can be billed: post an audited write-off with the reason, instead of silently dropping the toll.
    /// <paramref name="plate"/> ("TX-ABC1234") is the plate actually looked up, which after a review is the reviewer's
    /// corrected read, not the camera's. Without it, the camera's read is used (the toll stays attributed to it).
    /// </summary>
    private Task<TransactionOutcome> WriteOffAsync(string reason, string? plate = null)
    {
        ResolveReview($"Written off: {reason}", null);

        // Reference for the unbilled toll in the ledger (toll.account_balances groups by it). Using a misread plate here
        // would put the toll on another vehicle's balance. It can contain the plate or tag, so it never goes into a
        // summary or log line (see the Ledger.Post call below). The camera's own read stays in toll.staged_transactions.
        var reference = plate is not null ? $"UNBILLED:{plate}"
            : HasPlate ? $"UNBILLED:{Txn.PlateState}-{Txn.PlateNumber}"
            : $"UNBILLED:{Txn.TransponderId ?? Txn.TransactionId}";
        return PostToLedgerAsync(TxnOutcome.WrittenOff, reference, null, reason, TxnStatuses.WrittenOff);
    }

    /// <summary>The single exit of every path: record the outcome in the ledger, then set the final status.</summary>
    private async Task<TransactionOutcome> PostToLedgerAsync(TxnOutcome outcome, string accountRef, string? externalRef, string detail, string finalStatus)
    {
        SetStatus(TxnStatuses.PostingLedger, $"Posting {outcome} to ledger");
        var posting = new LedgerPostingRequest(Txn, kind, outcome, accountRef, externalRef, detail, review?.ReviewerId);

        // ── Activity: Ledger.Post (task queue toll-core) ─────────────────────────────────────────────────────
        // LedgerActivities.Post writes the outcome row and its double-entry ledger lines in ONE database transaction.
        // DB checks prevent double-posting if the activity is retried (e.g. the worker died after the commit but
        // before Temporal heard back): txn_outcomes.txn_id is the primary key, so a repeat hits ON CONFLICT and only
        // bumps post_attempts. Retries never give up: a charge already taken must always be credited.
        await Workflow.ExecuteActivityAsync(
            (LedgerActivities a) => a.PostAsync(posting),
            ActivityProfiles.Ledger($"Ledger: {outcome}")); // not accountRef: it can embed a plate or tag (DMV:…, UNBILLED:…)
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

    /// <summary>
    /// Moves to a new status: adds a timeline entry and updates the TollStatus search attribute, which powers UI
    /// filters and count queries (e.g. how many transactions are awaiting review).
    /// </summary>
    private void SetStatus(string newStatus, string note)
    {
        status = newStatus;
        Note(note);
        Workflow.UpsertTypedSearchAttributes(TollSearchAttributes.TollStatus.ValueSet(newStatus));
    }

    /// <summary>
    /// Adds to the timeline and logs that it happened. The note text stays out of the log: it can name a plate, tag or
    /// owner, and logs go to central logging unencrypted. Read the text with the GetView query (payload codec applies).
    /// </summary>
    private void Note(string note)
    {
        timeline.Add(new TimelineEntry(Workflow.UtcNow, status, note));
        Workflow.Logger.LogInformation("[{TxnId}] {Status} (timeline #{Entry})", Txn.TransactionId, status, timeline.Count);
    }

    [GeneratedRegex("^[A-Z0-9]{2,8}$")]
    private static partial Regex PlatePattern();

    [GeneratedRegex("^[A-Z]{2}$")]
    private static partial Regex StatePattern();
}
