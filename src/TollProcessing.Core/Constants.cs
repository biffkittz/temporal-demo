using Temporalio.Common;

namespace TollProcessing.Core;

/// <summary>
/// Task queues map 1:1 to worker roles ("workload-profile host targeting"). Each queue is polled by a
/// differently-sized/tuned worker deployment so that, e.g., a slow IOP Hub can never starve payment
/// processing, and a large XML file parse can never starve workflow tasks.
/// </summary>
public static class TaskQueues
{
    /// <summary>Workflow tasks only (deterministic orchestration code, CPU-light, cache-heavy).</summary>
    public const string Orchestration = "toll-orchestration";

    /// <summary>Batch-file download, validation and staging (memory/IO heavy, low concurrency).</summary>
    public const string Ingest = "toll-ingest";

    /// <summary>Payment gateway calls (rate limited server-side via MaxTaskQueueActivitiesPerSecond).</summary>
    public const string Payments = "toll-payments";

    /// <summary>IOP Hub submission + disposition polling (isolated: the hub is flaky and has 8h outages).</summary>
    public const string Iop = "toll-iop";

    /// <summary>Accounts / DMV lookups, invoicing, ledger and batch bookkeeping (high-concurrency IO).</summary>
    public const string Core = "toll-core";

    public static readonly IReadOnlyList<string> All = [Orchestration, Ingest, Payments, Iop, Core];
}

/// <summary>Deterministic, business-meaningful workflow IDs are the first line of duplicate defense.</summary>
public static class WorkflowIds
{
    /// <summary>Content-addressed: two drops of the same bytes can never be processed concurrently.</summary>
    public static string Batch(string sha256) => $"batch-{sha256.ToLowerInvariant()}";

    /// <summary>One workflow per toll transaction, forever (RejectDuplicate reuse policy).</summary>
    public static string Transaction(string transactionId) => $"txn-{transactionId}";

    public const string PollerSchedule = "ftp-poller";
}

/// <summary>Custom search attributes (registered on the dev server at startup) used for audit/ops queries.</summary>
public static class TollSearchAttributes
{
    public static readonly SearchAttributeKey<string> BatchId = SearchAttributeKey.CreateKeyword("BatchId");
    public static readonly SearchAttributeKey<string> TollStatus = SearchAttributeKey.CreateKeyword("TollStatus");
    public static readonly SearchAttributeKey<string> TxnKind = SearchAttributeKey.CreateKeyword("TxnKind");
    public static readonly SearchAttributeKey<string> AccountId = SearchAttributeKey.CreateKeyword("AccountId");
}

/// <summary>
/// ApplicationFailure "types". Workflows branch on these, and retry policies list the non-retryable ones.
/// Business outcomes (card declined, account not found) are modelled as return values, NOT errors.
/// </summary>
public static class ErrorTypes
{
    public const string CorruptBatchFile = "CorruptBatchFile";
    public const string InvalidBatchFile = "InvalidBatchFile";
    public const string BatchIdConflict = "BatchIdConflict";
    public const string InvalidRequest = "InvalidRequest";
    public const string RateLimited = "RateLimited";
    public const string ServiceInMaintenance = "ServiceInMaintenance";
    public const string DispositionPending = "DispositionPending";

    /// <summary>The IOP Hub sent a disposition status we don't recognize. Not an answer: retried, and alerted on.</summary>
    public const string UnexpectedIopStatus = "UnexpectedIopStatus";
    public const string InjectedFault = "InjectedFault";
}

/// <summary>Values of the TollStatus search attribute (also exposed via the workflow query).</summary>
public static class TxnStatuses
{
    public const string Received = "Received";
    public const string AccountLookup = "AccountLookup";
    public const string Charging = "Charging";
    public const string Invoicing = "Invoicing";
    public const string IopSubmitting = "IopSubmitting";
    public const string AwaitingIopDisposition = "AwaitingIopDisposition";
    public const string AwaitingPlateReview = "AwaitingPlateReview";
    public const string DmvLookup = "DmvLookup";
    public const string PostingLedger = "PostingLedger";
    public const string Paid = "Paid";
    public const string Invoiced = "Invoiced";
    public const string IopAccepted = "IopAccepted";
    public const string WrittenOff = "WrittenOff";

    public static readonly IReadOnlyList<string> InFlight =
        [Received, AccountLookup, Charging, Invoicing, IopSubmitting, AwaitingIopDisposition, AwaitingPlateReview, DmvLookup, PostingLedger];

    public static readonly IReadOnlyList<string> Terminal = [Paid, Invoiced, IopAccepted, WrittenOff];
}

public static class BatchStatuses
{
    public const string Staging = "Staging";
    public const string Dispatching = "Dispatching";
    public const string Dispatched = "Dispatched";
    public const string Quarantined = "Quarantined";
    public const string Duplicate = "Duplicate";

    /// <summary>The file had already left incoming/ because an earlier run archived, quarantined or de-duplicated it. Benign.</summary>
    public const string AlreadyHandled = "AlreadyHandled";

    /// <summary>The file vanished from incoming/ before any run processed it: tolls may be lost. Alert on this.</summary>
    public const string Missing = "Missing";
}

public static class Agencies
{
    /// <summary>The local "County Toll Authority". Any other transponder agency is an IOP (interoperability) read.</summary>
    public const string Local = "CTA";
}

/// <summary>Folders on the batch file service.</summary>
public static class FileFolders
{
    public const string Incoming = "incoming";
    public const string Archive = "archive";
    public const string Quarantine = "quarantine";
    public const string Duplicates = "duplicates";
}
