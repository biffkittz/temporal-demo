using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Temporalio.Activities;
using Temporalio.Exceptions;

namespace TollProcessing.Core.Clients;

/// <summary>
/// Single place where downstream HTTP semantics are translated into Temporal retry semantics:
/// <list type="bullet">
/// <item>429 → retryable, next attempt delayed by Retry-After (+ jitter) via ApplicationFailure.NextRetryDelay.</item>
/// <item>503 + Retry-After (planned maintenance) → same, so parked work waits server-side (a durable timer, no
///       thread or worker slot) instead of hammering the hub. Jitter spreads the herd when it comes back.</item>
/// <item>Retry-After is UNTRUSTED input, and NextRetryDelay overrides the activity's retry policy entirely (its
///       MaximumInterval, and it is checked against ScheduleToClose). So a hint is clamped to
///       [<see cref="MinRetryDelay"/>, the activity's own MaximumInterval]: an 8-hour window is retried every
///       MaximumInterval (recovery is noticed within that if it ends early); a "30 days" header can't park a
///       payment; a zero or past value is ignored (the policy's backoff applies) instead of retrying instantly.</item>
/// <item>400/422 → non-retryable (retrying a bad request can never succeed).</item>
/// <item>Everything else (5xx, timeouts, connection refused) → plain exception → retry policy backoff.</item>
/// </list>
/// NOTE: there is deliberately NO Polly/resilience handler on these HttpClients. Retrying inside an activity
/// hides failures from Temporal, multiplies attempts, and blows through StartToClose. Temporal owns retries.
/// </summary>
public static class ExternalHttp
{
    public static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    /// <summary>Floor for a server-supplied retry delay.</summary>
    public static readonly TimeSpan MinRetryDelay = TimeSpan.FromSeconds(1);

    /// <summary>Cap used outside an activity, or if the activity's retry policy has no MaximumInterval.</summary>
    public static readonly TimeSpan DefaultMaxRetryDelay = TimeSpan.FromMinutes(10);

    /// <summary>Inside an activity, Retry-After is capped at that activity's retry-policy MaximumInterval.</summary>
    public static Task EnsureSuccessAsync(HttpResponseMessage response, string system, CancellationToken ct) =>
        EnsureSuccessAsync(response, system, CurrentMaxRetryDelay(), ct);

    public static async Task EnsureSuccessAsync(HttpResponseMessage response, string system, TimeSpan maxRetryDelay, CancellationToken ct)
    {
        if (response.IsSuccessStatusCode)
        {
            return;
        }

        var code = (int)response.StatusCode;
        var body = await SafeReadAsync(response, ct);
        var retryAfter = GetRetryAfter(response);
        TimeSpan? delay = retryAfter is { } hint ? RetryDelay(hint, maxRetryDelay) : null;

        throw code switch
        {
            // No usable hint → null NextRetryDelay → the retry policy's exponential backoff.
            429 => new ApplicationFailureException(
                delay is { } d
                    ? $"{system} rate limit exceeded (HTTP 429); retrying in {d.TotalSeconds:0.#}s"
                    : $"{system} rate limit exceeded (HTTP 429); backing off per retry policy",
                ErrorTypes.RateLimited,
                nextRetryDelay: delay),
            503 when delay is not null => new ApplicationFailureException(
                $"{system} unavailable (HTTP 503, maintenance); Retry-After {retryAfter!.Value.TotalSeconds:0}s, next attempt in {delay.Value.TotalSeconds:0}s. {body}",
                ErrorTypes.ServiceInMaintenance,
                nextRetryDelay: delay),
            400 or 422 => new ApplicationFailureException(
                $"{system} rejected the request (HTTP {code}): {body}",
                ErrorTypes.InvalidRequest,
                nonRetryable: true),
            _ => (Exception)new HttpRequestException($"{system} returned HTTP {code}: {body}", null, response.StatusCode),
        };
    }

    public static async Task<T> ReadAsync<T>(HttpResponseMessage response, string system, CancellationToken ct)
    {
        await EnsureSuccessAsync(response, system, ct);
        return await response.Content.ReadFromJsonAsync<T>(Json, ct)
            ?? throw new InvalidOperationException($"{system} returned an empty body");
    }

    /// <summary>GET that maps 404 to null (a "not found" lookup is a business answer, not a failure).</summary>
    public static async Task<T?> GetOrNullAsync<T>(HttpClient http, string path, string system, CancellationToken ct)
        where T : class
    {
        using var response = await http.GetAsync(path, ct);
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        return await ReadAsync<T>(response, system, ct);
    }

    public static async Task<T> PostAsync<T>(HttpClient http, string path, object body, string? idempotencyKey, string system, CancellationToken ct)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, path) { Content = JsonContent.Create(body, options: Json) };
        if (idempotencyKey is not null)
        {
            request.Headers.Add("Idempotency-Key", idempotencyKey);
        }

        using var response = await http.SendAsync(request, ct);
        return await ReadAsync<T>(response, system, ct);
    }

    /// <summary>
    /// Turns a (positive) Retry-After into a retry delay: at least <see cref="MinRetryDelay"/>, plus jitter, and
    /// never more than <paramref name="max"/>. A hint beyond the cap retries AT the cap, spread over its last 20%
    /// (max 5 min) so parked work doesn't move in lockstep.
    /// </summary>
    public static TimeSpan RetryDelay(TimeSpan retryAfter, TimeSpan max)
    {
        max = max < MinRetryDelay ? MinRetryDelay : max;
        var delay = WithJitter(retryAfter < MinRetryDelay ? MinRetryDelay : retryAfter);
        return delay <= max ? delay : max - Jitter(max);
    }

    /// <summary>Adds up to 20% (max 5 min) random delay so retries don't all land on the same second.</summary>
    public static TimeSpan WithJitter(TimeSpan delay) => delay + Jitter(delay);

    private static TimeSpan Jitter(TimeSpan delay) =>
        TimeSpan.FromMilliseconds(Random.Shared.NextDouble() * Math.Min(delay.TotalMilliseconds * 0.2, TimeSpan.FromMinutes(5).TotalMilliseconds));

    private static TimeSpan CurrentMaxRetryDelay() =>
        ActivityExecutionContext.HasCurrent && ActivityExecutionContext.Current.Info.RetryPolicy?.MaximumInterval is { } max && max > TimeSpan.Zero
            ? max
            : DefaultMaxRetryDelay;

    /// <summary>The Retry-After hint, or null when absent, zero, or a date already in the past (no usable hint).</summary>
    private static TimeSpan? GetRetryAfter(HttpResponseMessage response)
    {
        var header = response.Headers.RetryAfter;
        var wait = header?.Delta ?? (header?.Date is { } date ? date - DateTimeOffset.UtcNow : null);
        return wait > TimeSpan.Zero ? wait : null;
    }

    private static async Task<string> SafeReadAsync(HttpResponseMessage response, CancellationToken ct)
    {
        try
        {
            var text = await response.Content.ReadAsStringAsync(ct);
            return text.Length > 300 ? text[..300] + "…" : text;
        }
        catch
        {
            return string.Empty;
        }
    }
}
