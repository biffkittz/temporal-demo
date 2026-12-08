using Temporalio.Activities;

namespace TollProcessing.Core.Activities;

/// <summary>
/// The deadline of the CURRENT activity attempt, used to bound IO.
///
/// Temporal enforces StartToClose and heartbeat timeouts on the server. The .NET SDK cancels the activity's
/// CancellationToken locally only ~5s AFTER that (CancelReason=Timeout; measured on SDK 1.22 / Server 1.32). Until
/// then a hung call keeps its worker slot even though the server has already scheduled the retry, which may be
/// waiting for that very slot. So IO is bounded by the attempt's own deadline minus a margin: the attempt fails fast
/// with a retryable TimeoutException, frees its slot before the server times it out, and the retry starts at once.
/// This is safe for side-effecting calls because every one of them carries an idempotency key.
/// </summary>
public static class AttemptDeadline
{
    /// <summary>How long before the deadline a call is abandoned (at most 10% of the governing timeout).</summary>
    public static readonly TimeSpan Margin = TimeSpan.FromSeconds(1);

    /// <summary>Time one IO call may take in the current activity attempt; null outside an activity or with no timeouts.</summary>
    public static TimeSpan? Remaining() =>
        ActivityExecutionContext.HasCurrent ? Remaining(ActivityExecutionContext.Current.Info, DateTime.UtcNow) : null;

    /// <summary>
    /// The tightest of StartToClose (from this attempt's start), ScheduleToClose (from first scheduling) and the
    /// heartbeat timeout, minus <see cref="Margin"/>. The heartbeat timeout restarts with every heartbeat, so it is
    /// counted from now: activities heartbeat before each call, or stream a long one and heartbeat as it progresses
    /// (staging's download, via <c>AttemptDeadlineHandler.ReadBodyAsync</c>).
    /// Server timestamps vs the local clock: skew shifts the budget by the skew, which is why there is a margin.
    /// </summary>
    public static TimeSpan? Remaining(ActivityInfo info, DateTime utcNow)
    {
        TimeSpan? budget = null;
        Bound(info.StartToCloseTimeout, info.StartedTime);
        Bound(info.ScheduleToCloseTimeout, info.ScheduledTime);
        Bound(info.HeartbeatTimeout, utcNow);
        return budget;

        void Bound(TimeSpan? timeout, DateTime from)
        {
            if (timeout is not { } t || t <= TimeSpan.Zero)
            {
                return;
            }

            var margin = t / 10 < Margin ? t / 10 : Margin;
            var left = from + t - utcNow - margin;
            left = left > TimeSpan.Zero ? left : TimeSpan.Zero;
            budget = budget is { } b && b < left ? b : left;
        }
    }
}
