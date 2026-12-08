using System.Net;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Temporalio.Api.Enums.V1;
using Temporalio.Exceptions;
using Temporalio.Testing;
using TollProcessing.Core;
using TollProcessing.Core.Activities;
using TollProcessing.Core.Clients;

namespace TollProcessing.Tests;

/// <summary>
/// Review finding 1.6: Iop.GetDisposition passed on any status other than "Pending", and the workflow read anything
/// not "Accepted" as a rejection, so "InReview", an empty status or a renamed field billed the plate owner for a
/// toll the home agency might still pay. The real activity and client against a scripted hub.
/// </summary>
public class IopDispositionTests
{
    private sealed class Hub(string json) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct) =>
            Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(json, Encoding.UTF8, "application/json") });
    }

    private static Task<Core.Models.IopDisposition> AskAsync(string json)
    {
        var activities = new IopActivities(
            new IopHubClient(new HttpClient(new Hub(json)) { BaseAddress = new Uri("http://hub.test/iop/") }),
            NullLogger<IopActivities>.Instance);
        return new ActivityEnvironment().RunAsync(() => activities.GetDispositionAsync("IOP-1"));
    }

    [Theory]
    [InlineData("Accepted", true)]
    [InlineData("accepted", true)]
    [InlineData("Rejected", false)]
    public async Task Accepted_and_rejected_are_answers(string status, bool accepted)
    {
        var disposition = await AskAsync($$"""{"submissionId":"IOP-1","status":"{{status}}","reason":null}""");

        Assert.Equal(accepted, disposition.Accepted);
    }

    [Fact]
    public async Task Pending_is_a_benign_retry()
    {
        var ex = await Assert.ThrowsAsync<ApplicationFailureException>(() => AskAsync("""{"submissionId":"IOP-1","status":"Pending"}"""));

        Assert.Equal(ErrorTypes.DispositionPending, ex.ErrorType);
        Assert.Equal(ApplicationErrorCategory.Benign, ex.Category);
    }

    [Theory]
    [InlineData("""{"submissionId":"IOP-1","status":"InReview"}""", "\"InReview\"")]
    [InlineData("""{"submissionId":"IOP-1","status":""}""", "\"\"")]
    [InlineData("""{"submissionId":"IOP-1","status":null}""", "(missing)")]
    [InlineData("""{"submissionId":"IOP-1","dispositionStatus":"Accepted"}""", "(missing)")] // renamed field
    public async Task Any_other_status_is_a_retryable_alerting_failure_not_a_rejection(string json, string shown)
    {
        var ex = await Assert.ThrowsAsync<ApplicationFailureException>(() => AskAsync(json));

        Assert.Equal(ErrorTypes.UnexpectedIopStatus, ex.ErrorType);
        Assert.False(ex.NonRetryable); // keep asking: a fixed mapping or hub applies on the next retry
        Assert.NotEqual(ApplicationErrorCategory.Benign, ex.Category); // shows in error logs and failure metrics
        Assert.Contains($"status {shown} for IOP-1", ex.Message);
    }
}
