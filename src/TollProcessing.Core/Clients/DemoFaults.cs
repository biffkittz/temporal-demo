using System.Net.Http.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace TollProcessing.Core.Clients;

/// <summary>
/// DEMO-ONLY: fault settings for code we own, set from the ops console or scripts/chaos.sh, e.g. "crash after the
/// ledger commit but before the activity reports success". Activities read the current value from memory and never
/// call out for it. Every rate stays 0 unless DEMO_FAULTS=true starts the <see cref="DemoFaultPoller"/>.
/// </summary>
public sealed class DemoFaults
{
    private double ledgerFailAfterCommitRate;

    /// <summary>Probability (0 to 1) that Ledger.Post "crashes" right after its database commit.</summary>
    public double LedgerFailAfterCommitRate
    {
        get => Volatile.Read(ref ledgerFailAfterCommitRate);
        internal set => Volatile.Write(ref ledgerFailAfterCommitRate, value);
    }
}

/// <summary>
/// DEMO-ONLY: keeps <see cref="DemoFaults"/> current from the mock services' fault settings (GET /chaos/ledger), every
/// 2 seconds. That's one request per worker process however many activities are running, and none on an activity's
/// own path. A failed refresh keeps the last values: a blip in the chaos endpoint must not switch an injected fault off.
/// </summary>
public sealed class DemoFaultPoller(IHttpClientFactory httpClients, DemoFaults faults, ILogger<DemoFaultPoller> logger, TimeSpan? interval = null)
    : BackgroundService
{
    public const string HttpClientName = "chaos";

    private readonly TimeSpan every = interval ?? TimeSpan.FromSeconds(2);
    private bool failing;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(every);
        do
        {
            await RefreshAsync(stoppingToken);
        }
        while (await timer.WaitForNextTickAsync(stoppingToken));
    }

    private async Task RefreshAsync(CancellationToken ct)
    {
        try
        {
            // A client per refresh is the IHttpClientFactory pattern: the factory pools handlers and rotates them.
            var settings = await httpClients.CreateClient(HttpClientName).GetFromJsonAsync<LedgerChaos>("ledger", ExternalHttp.Json, ct);
            faults.LedgerFailAfterCommitRate = settings?.FailAfterCommitRate ?? 0;
            if (failing)
            {
                failing = false;
                logger.LogInformation("Demo fault settings are reachable again");
            }
        }
        catch (Exception ex) when (!ct.IsCancellationRequested) // shutdown still stops the loop
        {
            if (!failing)
            {
                failing = true;
                logger.LogWarning("Demo fault settings unavailable ({Error}); keeping the last values", ex.Message);
            }
        }
    }

    private sealed record LedgerChaos(double FailAfterCommitRate);
}

public static class DemoFaultsRegistration
{
    /// <summary>
    /// Always registers <see cref="DemoFaults"/>, with every rate at 0. Only when <paramref name="enabled"/>
    /// (DEMO_FAULTS=true, which docker-compose.yml sets for the workers) does it also register the "chaos" HttpClient
    /// and the poller. Without it a worker makes no chaos calls, and no fault can be injected into it.
    /// </summary>
    public static IServiceCollection AddDemoFaults(this IServiceCollection services, bool enabled, string chaosUrl)
    {
        services.TryAddSingleton<DemoFaults>();
        if (enabled)
        {
            services.AddHttpClient(DemoFaultPoller.HttpClientName, c =>
            {
                c.BaseAddress = new Uri(chaosUrl);
                c.Timeout = TimeSpan.FromSeconds(2);
            });
            services.AddHostedService<DemoFaultPoller>();
        }

        return services;
    }
}
