using System.Diagnostics;
using System.Net;
using Temporalio.Activities;
using Temporalio.Client;
using Temporalio.Testing;
using Temporalio.Worker;
using Temporalio.Workflows;
using TollProcessing.Core.Activities;
using TollProcessing.Core.Clients;

namespace TollProcessing.Tests;

/// <summary>
/// IO made from an activity must end before the attempt's deadline. The SDK only cancels the activity token ~5s
/// AFTER a StartToClose/heartbeat timeout, and until then a hung call holds the worker slot its own retry may need.
/// </summary>
public class AttemptDeadlineTests
{
    private static readonly DateTime Now = new(2026, 12, 6, 12, 0, 0, DateTimeKind.Utc);

    private static ActivityInfo Info(TimeSpan? startToClose = null, TimeSpan? scheduleToClose = null, TimeSpan? heartbeat = null, TimeSpan? startedAgo = null, TimeSpan? scheduledAgo = null) =>
        ActivityEnvironment.DefaultInfo with
        {
            StartToCloseTimeout = startToClose,
            ScheduleToCloseTimeout = scheduleToClose,
            HeartbeatTimeout = heartbeat,
            StartedTime = Now - (startedAgo ?? TimeSpan.Zero),
            ScheduledTime = Now - (scheduledAgo ?? startedAgo ?? TimeSpan.Zero),
        };

    [Fact]
    public void Budget_is_what_is_left_of_start_to_close_minus_a_margin()
    {
        Assert.Equal(TimeSpan.FromSeconds(6), AttemptDeadline.Remaining(Info(TimeSpan.FromSeconds(10), startedAgo: TimeSpan.FromSeconds(3)), Now));
    }

    [Fact]
    public void Tightest_timeout_wins()
    {
        // 14-day disposition deadline with 2s left beats a fresh 15s StartToClose.
        var info = Info(TimeSpan.FromSeconds(15), scheduleToClose: TimeSpan.FromDays(14), scheduledAgo: TimeSpan.FromDays(14) - TimeSpan.FromSeconds(3));
        Assert.Equal(TimeSpan.FromSeconds(2), AttemptDeadline.Remaining(info, Now));

        // Staging: 10-minute StartToClose, but one call between heartbeats only gets the 30s heartbeat timeout.
        Assert.Equal(TimeSpan.FromSeconds(29), AttemptDeadline.Remaining(Info(TimeSpan.FromMinutes(10), heartbeat: TimeSpan.FromSeconds(30)), Now));
    }

    [Fact]
    public void Short_timeouts_get_a_proportional_margin_and_overdue_attempts_get_nothing()
    {
        Assert.Equal(TimeSpan.FromSeconds(1.8), AttemptDeadline.Remaining(Info(TimeSpan.FromSeconds(2)), Now));
        Assert.Equal(TimeSpan.Zero, AttemptDeadline.Remaining(Info(TimeSpan.FromSeconds(10), startedAgo: TimeSpan.FromSeconds(12)), Now));
    }

    [Fact]
    public void No_timeouts_means_no_budget()
    {
        Assert.Null(AttemptDeadline.Remaining(Info(), Now));
    }

    private static HttpClient Client(HttpMessageHandler inner) =>
        new(new AttemptDeadlineHandler { InnerHandler = inner }) { BaseAddress = new Uri("http://gateway.test/"), Timeout = TimeSpan.FromSeconds(60) };

    private static ActivityEnvironment InActivity(TimeSpan startToClose) =>
        new() { Info = Info(startToClose) with { StartedTime = DateTime.UtcNow, ScheduledTime = DateTime.UtcNow } };

    [Fact(Timeout = 10_000)]
    public async Task Hung_call_is_abandoned_just_before_the_attempt_deadline_not_at_HttpClient_Timeout()
    {
        using var http = Client(new StubHandler(async ct => { await Task.Delay(TimeSpan.FromSeconds(30), ct); return new HttpResponseMessage(HttpStatusCode.OK); }));
        var sw = Stopwatch.StartNew();

        var ex = await InActivity(TimeSpan.FromSeconds(2)).RunAsync(() => Assert.ThrowsAsync<TimeoutException>(() => http.PostAsync("gateway/charges", null)));

        Assert.InRange(sw.Elapsed, TimeSpan.FromSeconds(1.5), TimeSpan.FromSeconds(2)); // 2s - 10% margin, never past StartToClose
        Assert.Contains("gateway.test/gateway/charges", ex.Message);
        Assert.Contains("idempotency key", ex.Message);
    }

    [Fact(Timeout = 10_000)]
    public async Task Body_that_stalls_after_the_headers_is_bounded_too()
    {
        using var http = Client(new StubHandler(_ => Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK) { Content = new StallingContent() })));
        var sw = Stopwatch.StartNew();

        await InActivity(TimeSpan.FromSeconds(2)).RunAsync(() => Assert.ThrowsAsync<TimeoutException>(() => http.GetAsync("files/incoming/a.xml")));

        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(2), $"took {sw.Elapsed}");
    }

    [Fact(Timeout = 10_000)]
    public async Task Outside_an_activity_the_handler_does_nothing()
    {
        using var http = Client(new StubHandler(async ct => { await Task.Delay(300, ct); return new HttpResponseMessage(HttpStatusCode.OK); }));

        Assert.Equal(HttpStatusCode.OK, (await http.GetAsync("accounts/x")).StatusCode);
    }

    private sealed class StubHandler(Func<CancellationToken, Task<HttpResponseMessage>> respond) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) => respond(cancellationToken);
    }

    private sealed class StallingContent : HttpContent
    {
        protected override Task SerializeToStreamAsync(Stream stream, System.Net.TransportContext? context) =>
            SerializeToStreamAsync(stream, context, CancellationToken.None);

        protected override Task SerializeToStreamAsync(Stream stream, System.Net.TransportContext? context, CancellationToken cancellationToken) =>
            Task.Delay(TimeSpan.FromSeconds(30), cancellationToken);

        protected override bool TryComputeLength(out long length)
        {
            length = 0;
            return false;
        }
    }
}

/// <summary>
/// Real server, real SDK, ONE activity slot: the attempt that hangs must give its slot back before the server times
/// it out, so the retry runs immediately. Without the handler the retry waits for the SDK's local cancel
/// (StartToClose + ~5s).
/// </summary>
[Collection(DevServerCollection.Name)]
public class AttemptDeadlineSlotTests(DevServerFixture fx)
{
    [Fact(Timeout = 60_000)]
    public async Task Hung_attempt_frees_its_worker_slot_before_the_server_times_it_out()
    {
        var activities = new HangingGatewayActivities();
        var queue = $"deadline-{Guid.NewGuid():N}";
        using var worker = new TemporalWorker(fx.Env.Client, new TemporalWorkerOptions(queue) { MaxConcurrentActivities = 1 }
            .AddWorkflow<ChargeOnceWorkflow>()
            .AddAllActivities(activities));

        var sw = Stopwatch.StartNew();
        var attempts = await worker.ExecuteAsync(() => fx.Env.Client.ExecuteWorkflowAsync(
            (ChargeOnceWorkflow wf) => wf.RunAsync(), new($"deadline-{Guid.NewGuid():N}", queue)));

        Assert.Equal(2, attempts);
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(4.5), $"took {sw.Elapsed}: the hung attempt held the only slot past StartToClose (3s)");
        Assert.IsType<TimeoutException>(Assert.Single(activities.Failures));
    }

    [Workflow]
    public class ChargeOnceWorkflow
    {
        [WorkflowRun]
        public Task<int> RunAsync() => Workflow.ExecuteActivityAsync(
            (HangingGatewayActivities a) => a.ChargeAsync(),
            new() { StartToCloseTimeout = TimeSpan.FromSeconds(3), RetryPolicy = new() { InitialInterval = TimeSpan.FromMilliseconds(100) } });
    }

    public class HangingGatewayActivities
    {
        private readonly HttpClient http = new(new AttemptDeadlineHandler { InnerHandler = new GatewayThatHangsOnce() }) { BaseAddress = new Uri("http://gateway.test/") };

        public List<Exception> Failures { get; } = [];

        [Activity("Test.Charge")]
        public async Task<int> ChargeAsync()
        {
            try
            {
                using var response = await http.PostAsync("gateway/charges", null, ActivityExecutionContext.Current.CancellationToken);
                return ActivityExecutionContext.Current.Info.Attempt;
            }
            catch (Exception ex)
            {
                Failures.Add(ex);
                throw;
            }
        }

        /// <summary>Commits on the first call, then never answers it (the ambiguous-charge case).</summary>
        private sealed class GatewayThatHangsOnce : HttpMessageHandler
        {
            protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            {
                if (ActivityExecutionContext.Current.Info.Attempt == 1)
                {
                    await Task.Delay(TimeSpan.FromSeconds(30), cancellationToken);
                }

                return new HttpResponseMessage(HttpStatusCode.OK);
            }
        }
    }
}
