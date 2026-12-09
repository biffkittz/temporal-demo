using System.Net;
using System.Net.Http.Headers;
using Temporalio.Exceptions;
using TollProcessing.Core;
using TollProcessing.Core.Clients;

namespace TollProcessing.Tests;

/// <summary>
/// How downstream Retry-After hints become Temporal retry delays. A server-supplied NextRetryDelay overrides the
/// activity's retry policy entirely (including MaximumInterval, and checked against ScheduleToClose), so an
/// untrusted header must never be passed through raw. Verified on Server 1.32.2: NextRetryDelay = 0 makes the server
/// STOP retrying at once (RetryState=Timeout, one attempt) even with unlimited attempts and no ScheduleToClose - so a
/// "Retry-After: 0" must become "no hint", never a zero delay.
/// </summary>
public class ExternalHttpTests
{
    private static readonly TimeSpan Cap = TimeSpan.FromMinutes(10);

    private static async Task<Exception> FailureFor(HttpStatusCode code, Action<HttpResponseHeaders> headers)
    {
        using var response = new HttpResponseMessage(code) { Content = new StringContent("{}") };
        headers(response.Headers);
        return await Assert.ThrowsAnyAsync<Exception>(() => ExternalHttp.EnsureSuccessAsync(response, "Test", Cap, CancellationToken.None));
    }

    [Fact]
    public async Task Maintenance_window_longer_than_the_cap_retries_at_the_cap_so_an_early_end_is_noticed()
    {
        var ex = Assert.IsType<ApplicationFailureException>(await FailureFor(HttpStatusCode.ServiceUnavailable, h => h.RetryAfter = new(TimeSpan.FromHours(8))));

        Assert.Equal(ErrorTypes.ServiceInMaintenance, ex.ErrorType);
        Assert.InRange(ex.NextRetryDelay!.Value, Cap * 0.8, Cap); // spread below the cap, never above it
    }

    [Fact]
    public async Task Absurd_retry_after_cannot_park_a_money_moving_activity_for_days()
    {
        var ex = Assert.IsType<ApplicationFailureException>(await FailureFor(HttpStatusCode.TooManyRequests, h => h.RetryAfter = new(TimeSpan.FromDays(30))));

        Assert.Equal(ErrorTypes.RateLimited, ex.ErrorType);
        Assert.True(ex.NextRetryDelay <= Cap, $"delay {ex.NextRetryDelay} exceeds cap {Cap}");
    }

    [Fact]
    public async Task Short_retry_after_is_honored_with_a_little_jitter()
    {
        var ex = Assert.IsType<ApplicationFailureException>(await FailureFor(HttpStatusCode.TooManyRequests, h => h.RetryAfter = new(TimeSpan.FromSeconds(1))));

        Assert.InRange(ex.NextRetryDelay!.Value, TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1.2));
    }

    [Fact]
    public async Task Retry_after_date_in_the_past_is_ignored_so_the_retry_policy_backoff_applies()
    {
        var past = DateTimeOffset.UtcNow.AddMinutes(-5);

        var limited = Assert.IsType<ApplicationFailureException>(await FailureFor(HttpStatusCode.TooManyRequests, h => h.RetryAfter = new(past)));
        Assert.Equal(ErrorTypes.RateLimited, limited.ErrorType);
        Assert.Null(limited.NextRetryDelay); // NOT zero: the server reads a zero delay as "stop retrying" (temporalio/temporal#13010)

        // A 503 without a usable hint is plain unavailability: ordinary exponential backoff.
        Assert.IsType<HttpRequestException>(await FailureFor(HttpStatusCode.ServiceUnavailable, h => h.RetryAfter = new(past)));
    }

    [Fact]
    public async Task Retry_after_of_zero_seconds_is_ignored_too()
    {
        var ex = Assert.IsType<ApplicationFailureException>(await FailureFor(HttpStatusCode.TooManyRequests, h => h.RetryAfter = new(TimeSpan.Zero)));

        Assert.Null(ex.NextRetryDelay);
    }

    [Theory]
    [InlineData(HttpStatusCode.BadRequest)]
    [InlineData(HttpStatusCode.UnprocessableEntity)]
    public async Task Bad_request_is_non_retryable_so_it_fails_fast_instead_of_retrying_for_days(HttpStatusCode code)
    {
        // A Retry-After on a rejection must not make it retryable: resending the same bad request can never succeed.
        var ex = Assert.IsType<ApplicationFailureException>(await FailureFor(code, h => h.RetryAfter = new(TimeSpan.FromSeconds(5))));

        Assert.Equal(ErrorTypes.InvalidRequest, ex.ErrorType);
        Assert.True(ex.NonRetryable);
        Assert.Null(ex.NextRetryDelay);
    }
}
