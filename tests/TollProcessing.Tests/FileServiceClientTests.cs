using System.Net;
using TollProcessing.Core.Clients;

namespace TollProcessing.Tests;

/// <summary>
/// A file that is no longer where we expect it is an answer, not a transient failure: retrying can't bring it back.
/// Before this mapping, a 404 surfaced as a retryable error and the staging activity retried every minute forever.
/// </summary>
public class FileServiceClientTests
{
    private sealed class Reply(HttpStatusCode code) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct) =>
            Task.FromResult(new HttpResponseMessage(code) { Content = new StringContent("{}") });
    }

    private static FileServiceClient Client(HttpStatusCode code) =>
        new(new HttpClient(new Reply(code)) { BaseAddress = new Uri("http://files.test/") });

    [Fact]
    public async Task Download_of_a_file_that_is_gone_returns_null_instead_of_a_retryable_error() =>
        Assert.Null(await Client(HttpStatusCode.NotFound).DownloadAsync("incoming", "TXN_A.xml", CancellationToken.None));

    [Fact]
    public async Task Move_of_a_file_in_neither_folder_returns_false_instead_of_a_retryable_error() =>
        Assert.False(await Client(HttpStatusCode.NotFound).MoveAsync("TXN_A.xml", "incoming", "archive", CancellationToken.None));

    [Fact]
    public async Task Other_file_service_failures_are_still_retried() =>
        await Assert.ThrowsAsync<HttpRequestException>(() =>
            Client(HttpStatusCode.InternalServerError).DownloadAsync("incoming", "TXN_A.xml", CancellationToken.None));
}
