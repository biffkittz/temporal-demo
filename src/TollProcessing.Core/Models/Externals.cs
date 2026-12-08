namespace TollProcessing.Core.Models;

// Contracts of the external systems (Accounts, DMV, Payment Gateway, Invoicing, IOP Hub) and the ledger.

public sealed record AccountInfo(
    string AccountId,
    string HolderName,
    string Email,
    string MailingAddress,
    bool AutopayEnabled,
    string? PaymentToken,
    string Status);

public sealed record VehicleOwner(string PlateNumber, string PlateState, string OwnerName, string MailingAddress);

/// <summary>The idempotency key is the toll transaction ID: every retry of this charge is the SAME charge.</summary>
public sealed record ChargeRequest(string IdempotencyKey, string AccountId, string PaymentToken, long AmountCents, string Description);

/// <summary>A decline is a business outcome (Approved=false), not an exception, so it is never retried.</summary>
public sealed record ChargeResult(string ChargeId, bool Approved, string? DeclineCode, bool Replayed);

public sealed record InvoiceRequest(
    string IdempotencyKey,
    string TransactionId,
    string? AccountId,
    string BillToName,
    string BillToAddress,
    string? Email,
    long AmountCents,
    string Description);

public sealed record InvoiceResult(string InvoiceId, bool Replayed);

public sealed record IopSubmitRequest(
    string TransactionId,
    string HomeAgency,
    string TransponderId,
    string PlazaId,
    DateTimeOffset OccurredAt,
    long AmountCents);

public sealed record IopSubmission(string SubmissionId, bool Replayed);

/// <summary>
/// Status is "Accepted" or "Rejected". Iop.GetDisposition turns "Pending" into a retryable DispositionPending failure
/// and any other value into a retryable UnexpectedIopStatus failure, so the workflow never sees anything else.
/// </summary>
public sealed record IopDisposition(string SubmissionId, string Status, string? Reason)
{
    public bool Accepted => string.Equals(Status, "Accepted", StringComparison.OrdinalIgnoreCase);
}

public sealed record LedgerPostingRequest(
    TollTransaction Transaction,
    TxnKind Kind,
    TxnOutcome Outcome,
    string AccountRef,
    string? ExternalRef,
    string Detail,
    string? ReviewedBy);

public sealed record LedgerPostingResult(bool Inserted, int EntriesWritten, int PostAttempts);
