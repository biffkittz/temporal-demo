using TollProcessing.Core.Activities;

namespace TollProcessing.Core.Clients;

/// <summary>
/// Ends every outbound HTTP call made from an activity just before that attempt's deadline
/// (<see cref="AttemptDeadline"/>), including reading the response body. Registered on every HttpClient, so new
/// clients get it automatically; HttpClient.Timeout is only a backstop for calls made outside an activity.
///
/// One exception: a large download that heartbeats while it streams (<see cref="CallerStreamsBody"/>). One deadline
/// for the whole body would cap it at a heartbeat timeout however fast it was progressing, so this handler bounds only
/// the wait for its headers and <see cref="ReadBodyAsync"/> gives each read its own deadline.
/// </summary>
public sealed class AttemptDeadlineHandler : DelegatingHandler
{
    /// <summary>
    /// Set on a request whose caller streams a successful body itself with <see cref="ReadBodyAsync"/>, heartbeating
    /// as it goes. Send it with HttpCompletionOption.ResponseHeadersRead, or HttpClient buffers the body unbounded.
    /// Error bodies are small and still buffered here, inside the deadline.
    /// </summary>
    public static readonly HttpRequestOptionsKey<bool> CallerStreamsBody = new("TollProcessing.CallerStreamsBody");

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        if (AttemptDeadline.Remaining() is not { } budget)
        {
            return await base.SendAsync(request, cancellationToken);
        }

        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(budget);
        HttpResponseMessage? response = null;
        try
        {
            response = await base.SendAsync(request, deadline.Token);

            // HttpClient would otherwise buffer the body AFTER this handler returns, outside the deadline.
            if (!response.IsSuccessStatusCode || !request.Options.TryGetValue(CallerStreamsBody, out var streamed) || !streamed)
            {
                await response.Content.LoadIntoBufferAsync(deadline.Token);
            }

            return response;
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            response?.Dispose();
            throw new TimeoutException(
                $"{request.Method} {Describe(request.RequestUri)} got no complete response within {budget.TotalSeconds:0.0}s; abandoned just " +
                "before this activity attempt's deadline so the retry gets the worker slot. Outcome unknown: the retry reuses the idempotency key.");
        }
        catch
        {
            response?.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Reads a streamed body (<see cref="CallerStreamsBody"/>). <paramref name="onProgress"/> runs after every read
    /// with the bytes received so far, and MUST heartbeat if the activity has a heartbeat timeout: the next read's
    /// budget assumes the heartbeat clock was just reset. The callback chooses the heartbeat details, so a resume point
    /// saved by an earlier attempt is kept rather than overwritten.
    /// Each read ends just before the attempt's deadline, recomputed after every heartbeat: a transfer that keeps
    /// moving can use the whole StartToClose, while one that stalls fails within a heartbeat timeout of its last bytes.
    /// </summary>
    public static async Task<byte[]> ReadBodyAsync(HttpResponseMessage response, Action<long> onProgress, CancellationToken ct)
    {
        await using var stream = await response.Content.ReadAsStreamAsync(ct);
        using var body = new MemoryStream(response.Content.Headers.ContentLength is { } length and > 0 and < int.MaxValue ? (int)length : 0);
        var buffer = new byte[1 << 20]; // up to 1 MiB per read; a read returns as soon as ANY bytes arrive
        while (true)
        {
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var budget = AttemptDeadline.Remaining();
            if (budget is { } b)
            {
                deadline.CancelAfter(b);
            }

            int read;
            try
            {
                read = await stream.ReadAsync(buffer, deadline.Token);
            }
            catch (OperationCanceledException) when (deadline.IsCancellationRequested && !ct.IsCancellationRequested)
            {
                throw new TimeoutException(
                    $"GET {Describe(response.RequestMessage?.RequestUri)}: no more data within {budget!.Value.TotalSeconds:0.0}s ({body.Length:N0} bytes received); " +
                    "abandoned just before this activity attempt's deadline (heartbeat timeout or StartToClose) so the retry gets the worker slot.");
            }

            if (read == 0)
            {
                return body.ToArray();
            }

            body.Write(buffer, 0, read);
            onProgress(body.Length);
        }
    }

    /// <summary>Host plus the first two path segments (e.g. "gateway/charges"): enough to debug, no plates or IDs.</summary>
    private static string Describe(Uri? uri) =>
        uri is null ? "(no uri)" : $"{uri.Host}/{string.Concat(uri.Segments.Skip(1).Take(2)).TrimEnd('/')}";
}
