using TollProcessing.Core.Activities;

namespace TollProcessing.Core.Clients;

/// <summary>
/// Ends every outbound HTTP call made from an activity just before that attempt's deadline
/// (<see cref="AttemptDeadline"/>), including reading the response body. Registered on every HttpClient, so new
/// clients get it automatically; HttpClient.Timeout is only a backstop for calls made outside an activity.
/// </summary>
public sealed class AttemptDeadlineHandler : DelegatingHandler
{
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
            await response.Content.LoadIntoBufferAsync(deadline.Token);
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

    /// <summary>Host plus the first two path segments (e.g. "gateway/charges"): enough to debug, no plates or IDs.</summary>
    private static string Describe(Uri? uri) =>
        uri is null ? "(no uri)" : $"{uri.Host}/{string.Concat(uri.Segments.Skip(1).Take(2)).TrimEnd('/')}";
}
