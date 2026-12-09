using System.Diagnostics;
using System.Net;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using TollProcessing.Core.Clients;

namespace TollProcessing.Tests;

/// <summary>
/// Review finding 2.1: demo fault injection used to fetch its settings from inside Ledger.Post, after the commit. Every
/// in-flight post fetched at once when the 2 s cache expired; a single failed fetch switched an injected fault off for
/// everyone; the HttpClient was captured for the process lifetime; and production workers made the calls too.
/// </summary>
public class DemoFaultsTests
{
    private const string ChaosUrl = "http://mock-services.test/chaos/";

    /// <summary>What mock-services actually returns for GET /chaos/ledger after `scripts/chaos.sh ledger fail-after-commit 30`.</summary>
    private const string MockReply = """
        {"errorRate":0,"latencyMs":0,"outageUntil":null,"rateLimitPerSecond":0,"hangAfterCommitRate":0,"hangSeconds":30,"dispositionDelaySeconds":8,"failAfterCommitRate":0.3,"inOutage":false}
        """;

    /// <summary>Scripted GET /chaos/ledger: 1-based call number → reply.</summary>
    private sealed class ChaosEndpoint(Func<int, HttpStatusCode> status) : HttpMessageHandler
    {
        private int calls;

        public int Calls => Volatile.Read(ref calls);

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            Assert.Equal("/chaos/ledger", request.RequestUri!.AbsolutePath);
            var code = status(Interlocked.Increment(ref calls));
            return Task.FromResult(new HttpResponseMessage(code)
            {
                Content = new StringContent(code == HttpStatusCode.OK ? MockReply : "boom", Encoding.UTF8, "application/json"),
            });
        }
    }

    private static ServiceProvider Services(bool enabled, ChaosEndpoint? endpoint = null)
    {
        var services = new ServiceCollection().AddLogging();
        services.AddDemoFaults(enabled, ChaosUrl);
        if (endpoint is not null)
        {
            services.AddHttpClient(DemoFaultPoller.HttpClientName).ConfigurePrimaryHttpMessageHandler(() => endpoint);
        }

        return services.BuildServiceProvider();
    }

    private static DemoFaultPoller Poller(ServiceProvider sp, TimeSpan interval) =>
        new(sp.GetRequiredService<IHttpClientFactory>(), sp.GetRequiredService<DemoFaults>(), NullLogger<DemoFaultPoller>.Instance, interval);

    [Fact]
    public void Without_DEMO_FAULTS_there_is_no_poller_and_no_chaos_client()
    {
        using var sp = Services(enabled: false);

        Assert.Empty(sp.GetServices<IHostedService>());
        Assert.Null(sp.GetService<IHttpClientFactory>()); // nothing that could make a chaos call
        Assert.Equal(0, sp.GetRequiredService<DemoFaults>().LedgerFailAfterCommitRate);
    }

    [Fact]
    public void With_DEMO_FAULTS_the_poller_runs_as_a_hosted_service()
    {
        using var sp = Services(enabled: true);

        Assert.IsType<DemoFaultPoller>(Assert.Single(sp.GetServices<IHostedService>()));
    }

    [Fact(Timeout = 10_000)]
    public async Task One_fetch_per_interval_however_many_activities_read_the_rate()
    {
        var endpoint = new ChaosEndpoint(_ => HttpStatusCode.OK);
        using var sp = Services(enabled: true, endpoint);
        var faults = sp.GetRequiredService<DemoFaults>();
        var poller = Poller(sp, TimeSpan.FromMilliseconds(100));

        var sw = Stopwatch.StartNew();
        await poller.StartAsync(CancellationToken.None);
        long reads = 0;
        await Task.WhenAll(Enumerable.Range(0, 100).Select(reader => Task.Run(async () =>
        {
            while (sw.Elapsed < TimeSpan.FromMilliseconds(600))
            {
                _ = faults.LedgerFailAfterCommitRate;
                Interlocked.Increment(ref reads);
                await Task.Yield();
            }
        })));
        await poller.StopAsync(CancellationToken.None);

        Assert.Equal(0.3, faults.LedgerFailAfterCommitRate);
        Assert.InRange(endpoint.Calls, 3, (int)(sw.ElapsedMilliseconds / 100) + 2); // ~6, not one per read
        Assert.True(reads > 1000, $"only {reads} reads");
    }

    [Fact(Timeout = 10_000)]
    public async Task A_failed_refresh_keeps_the_injected_fault_instead_of_switching_it_off()
    {
        var endpoint = new ChaosEndpoint(call => call == 1 ? HttpStatusCode.OK : HttpStatusCode.InternalServerError);
        using var sp = Services(enabled: true, endpoint);
        var poller = Poller(sp, TimeSpan.FromMilliseconds(50));

        await poller.StartAsync(CancellationToken.None);
        while (endpoint.Calls < 4)
        {
            await Task.Delay(20);
        }

        await poller.StopAsync(CancellationToken.None);

        Assert.Equal(0.3, sp.GetRequiredService<DemoFaults>().LedgerFailAfterCommitRate);
    }
}
