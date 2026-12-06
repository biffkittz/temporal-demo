using Temporalio.Common;
using Temporalio.Workflows;
using TollProcessing.Core.Models;

namespace TollProcessing.Core.Workflows;

/// <summary>
/// Every activity call gets an explicit task queue (host targeting), StartToClose (detects hung/crashed
/// workers), and a retry policy chosen for that downstream system. MaximumInterval is a hard cap: ExternalHttp also
/// caps a downstream Retry-After at it (a raw NextRetryDelay would bypass the policy). No MaximumAttempts on money-moving or
/// ledger calls: per the agreed business rule we retry technical failures until the dependency recovers and
/// alert on attempt counts/latency instead of silently giving up (correctness over liveness).
/// </summary>
public static class ActivityProfiles
{
    private static RetryPolicy Retry(TimeSpan initial, TimeSpan max, float backoff = 2f, params string[] nonRetryable) => new()
    {
        InitialInterval = initial,
        MaximumInterval = max,
        BackoffCoefficient = backoff,
        MaximumAttempts = 0, // unlimited; bounded by ScheduleToClose where one is set
        NonRetryableErrorTypes = nonRetryable,
    };

    /// <summary>Listing the incoming folder. Bounded: a failed poll is simply retried by the next schedule tick.</summary>
    public static ActivityOptions FileListing() => new()
    {
        TaskQueue = TaskQueues.Ingest,
        StartToCloseTimeout = TimeSpan.FromSeconds(30),
        ScheduleToCloseTimeout = TimeSpan.FromMinutes(1),
        RetryPolicy = Retry(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(10)),
    };

    /// <summary>Heavy download + parse + stage. Heartbeat detects a dead worker in 30s instead of 10 minutes.</summary>
    public static ActivityOptions Staging(string fileName) => new()
    {
        TaskQueue = TaskQueues.Ingest,
        StartToCloseTimeout = TimeSpan.FromMinutes(10),
        HeartbeatTimeout = TimeSpan.FromSeconds(30),
        RetryPolicy = Retry(TimeSpan.FromSeconds(2), TimeSpan.FromMinutes(1), 2f,
            ErrorTypes.CorruptBatchFile, ErrorTypes.InvalidBatchFile, ErrorTypes.BatchIdConflict),
        Summary = $"Validate + stage {fileName}",
    };

    public static ActivityOptions FileDisposition(string summary) => new()
    {
        TaskQueue = TaskQueues.Ingest,
        StartToCloseTimeout = TimeSpan.FromSeconds(30),
        RetryPolicy = Retry(TimeSpan.FromSeconds(1), TimeSpan.FromMinutes(1)),
        Summary = summary,
    };

    public static ActivityOptions Bookkeeping(string? summary = null) => new()
    {
        TaskQueue = TaskQueues.Core,
        StartToCloseTimeout = TimeSpan.FromSeconds(30),
        RetryPolicy = Retry(TimeSpan.FromSeconds(1), TimeSpan.FromMinutes(1)),
        Summary = summary,
    };

    public static ActivityOptions Lookup(string summary) => new()
    {
        TaskQueue = TaskQueues.Core,
        StartToCloseTimeout = TimeSpan.FromSeconds(10),
        RetryPolicy = Retry(TimeSpan.FromSeconds(1), TimeSpan.FromMinutes(1), 2f, ErrorTypes.InvalidRequest),
        Summary = summary,
    };

    /// <summary>
    /// StartToClose is intentionally SHORTER than the gateway's worst-case hang so an ambiguous call is retried
    /// quickly - safe only because the idempotency key (the transaction id) makes the retry the same charge.
    /// The call itself gives up ~1s before StartToClose (AttemptDeadlineHandler), freeing the worker slot first.
    /// </summary>
    public static ActivityOptions Payment(string summary) => new()
    {
        TaskQueue = TaskQueues.Payments,
        StartToCloseTimeout = TimeSpan.FromSeconds(10),
        RetryPolicy = Retry(TimeSpan.FromSeconds(2), TimeSpan.FromMinutes(2), 2f, ErrorTypes.InvalidRequest),
        Summary = summary,
    };

    public static ActivityOptions Invoice(string summary) => new()
    {
        TaskQueue = TaskQueues.Core,
        StartToCloseTimeout = TimeSpan.FromSeconds(15),
        RetryPolicy = Retry(TimeSpan.FromSeconds(2), TimeSpan.FromMinutes(2), 2f, ErrorTypes.InvalidRequest),
        Summary = summary,
    };

    /// <summary>
    /// Submission rides out flakiness with backoff, and maintenance windows via the hub's Retry-After - which
    /// ExternalHttp caps at this policy's MaximumInterval, so recovery is noticed within IopMaxRetryInterval.
    /// </summary>
    public static ActivityOptions IopSubmit(ProcessingPolicy policy, string summary) => new()
    {
        TaskQueue = TaskQueues.Iop,
        StartToCloseTimeout = TimeSpan.FromSeconds(15),
        RetryPolicy = Retry(TimeSpan.FromSeconds(2), policy.IopMaxRetryInterval, 2f, ErrorTypes.InvalidRequest),
        Summary = summary,
    };

    /// <summary>
    /// Retry-as-poll: fixed interval (backoff 1.0), overall deadline via ScheduleToClose. Expiry usually surfaces as
    /// ActivityFailureException with RetryState=Timeout wrapping the last attempt's failure - not as a
    /// TimeoutFailureException - because the server stops as soon as the next retry would land past the deadline.
    /// </summary>
    public static ActivityOptions IopDisposition(ProcessingPolicy policy, string summary) => new()
    {
        TaskQueue = TaskQueues.Iop,
        StartToCloseTimeout = TimeSpan.FromSeconds(15),
        ScheduleToCloseTimeout = policy.IopDispositionDeadline,
        RetryPolicy = Retry(policy.IopDispositionPollInterval, policy.IopDispositionPollInterval, 1f, ErrorTypes.InvalidRequest),
        Summary = summary,
    };

    /// <summary>
    /// One more disposition check after the deadline expired while the hub was unreachable. Technical failures
    /// retry until the hub answers (Retry-After honored up to IopMaxRetryInterval; no deadline: an outage is not an answer); a "still
    /// pending" answer is final here, so DispositionPending is non-retryable.
    /// </summary>
    public static ActivityOptions IopFinalDispositionCheck(ProcessingPolicy policy, string summary) => new()
    {
        TaskQueue = TaskQueues.Iop,
        StartToCloseTimeout = TimeSpan.FromSeconds(15),
        RetryPolicy = Retry(TimeSpan.FromSeconds(2), policy.IopMaxRetryInterval, 2f, ErrorTypes.InvalidRequest, ErrorTypes.DispositionPending),
        Summary = summary,
    };

    public static ActivityOptions Ledger(string summary) => new()
    {
        TaskQueue = TaskQueues.Core,
        StartToCloseTimeout = TimeSpan.FromSeconds(15),
        RetryPolicy = Retry(TimeSpan.FromSeconds(1), TimeSpan.FromMinutes(1)),
        Summary = summary,
    };
}
