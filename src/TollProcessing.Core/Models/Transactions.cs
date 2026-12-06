using System.Text.Json.Serialization;

namespace TollProcessing.Core.Models;

[JsonConverter(typeof(JsonStringEnumConverter<TxnKind>))]
public enum TxnKind
{
    /// <summary>Transponder issued by the local authority: charge the linked account.</summary>
    LocalTransponder,

    /// <summary>Transponder from another regional authority: submit through the IOP Hub.</summary>
    InteropTransponder,

    /// <summary>No transponder read; only a plate image (video toll / toll-by-mail).</summary>
    PlateOnly,
}

[JsonConverter(typeof(JsonStringEnumConverter<TxnOutcome>))]
public enum TxnOutcome
{
    Paid,
    Invoiced,
    IopReceivable,
    WrittenOff,
}

/// <summary>
/// A single toll event as captured at the plaza. Small (~300 bytes) so it is safe to pass as workflow
/// input; the batch file itself never goes into workflow history (claim-check pattern via Postgres).
/// </summary>
public sealed record TollTransaction(
    string TransactionId,
    string BatchId,
    int Seq,
    string PlazaId,
    int Lane,
    DateTimeOffset OccurredAt,
    int VehicleClass,
    long AmountCents,
    string? TransponderId,
    string? TransponderAgency,
    string? PlateNumber,
    string? PlateState,
    double? PlateConfidence,
    string? ImageRef);

public static class TxnClassifier
{
    public static TxnKind Classify(TollTransaction txn) =>
        txn.TransponderId is null ? TxnKind.PlateOnly
        : string.Equals(txn.TransponderAgency, Agencies.Local, StringComparison.OrdinalIgnoreCase) ? TxnKind.LocalTransponder
        : TxnKind.InteropTransponder;
}

/// <summary>
/// Business knobs that influence workflow control flow. They travel as workflow INPUT (schedule → poller →
/// batch → transaction) rather than being read from config inside workflow code, which keeps replay
/// deterministic and lets in-flight workflows keep the policy they started with.
/// </summary>
public sealed record ProcessingPolicy
{
    /// <summary>Children started per page (one workflow task). Bounded to keep WFT completions small.</summary>
    public int DispatchPageSize { get; init; } = 500;

    /// <summary>Children started per batch run before continue-as-new. Must stay well below the 2,000 pending-child limit.</summary>
    public int MaxChildrenPerRun { get; init; } = 1000;

    /// <summary>OCR confidence below this goes to a human plate reviewer.</summary>
    public double PlateReviewConfidenceThreshold { get; init; } = 0.85;

    /// <summary>Review SLA; after this the transaction is written off (audited) instead of guessing a plate.</summary>
    public TimeSpan PlateReviewTimeout { get; init; } = TimeSpan.FromHours(48);

    /// <summary>How often to poll the IOP Hub for a disposition (implemented as fixed-interval activity retry).</summary>
    public TimeSpan IopDispositionPollInterval { get; init; } = TimeSpan.FromMinutes(15);

    /// <summary>Give up waiting for the home agency after this long (covers multiple 8h maintenance windows).</summary>
    public TimeSpan IopDispositionDeadline { get; init; } = TimeSpan.FromDays(14);

    /// <summary>
    /// Longest wait between IOP submit attempts: caps exponential backoff AND the hub's Retry-After (so a maintenance
    /// window that ends early is noticed within this interval).
    /// </summary>
    public TimeSpan IopMaxRetryInterval { get; init; } = TimeSpan.FromMinutes(10);

    public static ProcessingPolicy Production => new();

    /// <summary>Same semantics, compressed time so the demo shows timeouts in minutes instead of days.</summary>
    public static ProcessingPolicy Demo => new()
    {
        DispatchPageSize = 100,
        MaxChildrenPerRun = 300,
        PlateReviewTimeout = TimeSpan.FromMinutes(3),
        IopDispositionPollInterval = TimeSpan.FromSeconds(5),
        IopDispositionDeadline = TimeSpan.FromMinutes(30),
        IopMaxRetryInterval = TimeSpan.FromSeconds(20),
    };
}

public sealed record TollTransactionInput(TollTransaction Transaction, ProcessingPolicy Policy);

public sealed record TransactionOutcome(
    string TransactionId,
    TxnOutcome Outcome,
    string? AccountRef,
    string? ExternalRef,
    string Detail);

/// <summary>Payload of the SubmitPlateReview workflow Update (human-in-the-loop).</summary>
public sealed record PlateReviewDecision(
    string ReviewerId,
    bool Readable,
    string? PlateNumber,
    string? PlateState,
    string? Notes = null);

/// <summary>Returned to the reviewer by the Update once the workflow has acted on their decision.</summary>
public sealed record PlateReviewResult(string TransactionId, string Resolution, string? MatchedTo);

public sealed record TimelineEntry(DateTime AtUtc, string Status, string Note);

/// <summary>Query result: everything an operator or reviewer needs without reading raw history.</summary>
public sealed record TransactionView(
    TollTransaction Transaction,
    TxnKind Kind,
    string Status,
    DateTime? ReviewDeadlineUtc,
    PlateReviewDecision? Review,
    IReadOnlyList<TimelineEntry> Timeline);
