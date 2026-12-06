using System.Collections.Concurrent;

namespace TollProcessing.MockServices;

/// <summary>Fault-injection settings for one simulated external system.</summary>
public sealed record ServiceChaos
{
    /// <summary>Probability (0..1) of answering HTTP 500 (plain transient failure, exponential backoff).</summary>
    public double ErrorRate { get; init; }

    /// <summary>Extra latency added to each request.</summary>
    public int LatencyMs { get; init; }

    /// <summary>While set and in the future: every request gets 503 + Retry-After (planned maintenance window).</summary>
    public DateTimeOffset? OutageUntil { get; init; }

    /// <summary>Requests/second before answering 429 + Retry-After (0 = unlimited).</summary>
    public double RateLimitPerSecond { get; init; }

    /// <summary>gateway only: probability of committing the charge and then hanging (simulates a lost response).</summary>
    public double HangAfterCommitRate { get; init; }

    public int HangSeconds { get; init; } = 30;

    /// <summary>iop only: how long the home agency takes to return a disposition.</summary>
    public int DispositionDelaySeconds { get; init; } = 8;

    /// <summary>ledger only (read by the workers): probability of "crashing" right after the DB commit.</summary>
    public double FailAfterCommitRate { get; init; }

    public bool InOutage => OutageUntil is { } until && until > DateTimeOffset.UtcNow;
}

public sealed record ChaosPatch(
    double? ErrorRate,
    int? LatencyMs,
    int? OutageSeconds,
    double? RateLimitPerSecond,
    double? HangAfterCommitRate,
    int? HangSeconds,
    int? DispositionDelaySeconds,
    double? FailAfterCommitRate);

public sealed class ChaosCounters
{
    public long Requests;
    public long InjectedErrors;
    public long RateLimited;
    public long OutageRejections;
    public long Hangs;
}

public sealed class ChaosRegistry
{
    public static readonly string[] Services = ["files", "accounts", "dmv", "gateway", "invoicing", "iop", "ledger"];

    private readonly ConcurrentDictionary<string, ServiceChaos> config = new();
    private readonly ConcurrentDictionary<string, TokenBucket> buckets = new();

    public ChaosRegistry() => Reset();

    public ConcurrentDictionary<string, ChaosCounters> Counters { get; } = new(Services.ToDictionary(s => s, _ => new ChaosCounters()));

    /// <summary>Baseline: the gateway has a contractual rate limit, and the IOP Hub is a little flaky even on a good day.</summary>
    public void Reset()
    {
        foreach (var s in Services)
        {
            config[s] = s switch
            {
                "gateway" => new ServiceChaos { RateLimitPerSecond = 25 },
                "iop" => new ServiceChaos { ErrorRate = 0.05 },
                _ => new ServiceChaos(),
            };
        }
    }

    public ServiceChaos Get(string service) => config.TryGetValue(service, out var c) ? c : new ServiceChaos();

    public IReadOnlyDictionary<string, ServiceChaos> All => config;

    public ServiceChaos Apply(string service, ChaosPatch p)
    {
        return config.AddOrUpdate(service, _ => Merge(new ServiceChaos(), p), (_, existing) => Merge(existing, p));

        static ServiceChaos Merge(ServiceChaos c, ChaosPatch p) => c with
        {
            ErrorRate = Math.Clamp(p.ErrorRate ?? c.ErrorRate, 0, 1),
            LatencyMs = Math.Max(0, p.LatencyMs ?? c.LatencyMs),
            OutageUntil = p.OutageSeconds switch
            {
                null => c.OutageUntil,
                <= 0 => null,
                var s => DateTimeOffset.UtcNow.AddSeconds(s.Value),
            },
            RateLimitPerSecond = Math.Max(0, p.RateLimitPerSecond ?? c.RateLimitPerSecond),
            HangAfterCommitRate = Math.Clamp(p.HangAfterCommitRate ?? c.HangAfterCommitRate, 0, 1),
            HangSeconds = Math.Max(1, p.HangSeconds ?? c.HangSeconds),
            DispositionDelaySeconds = Math.Max(0, p.DispositionDelaySeconds ?? c.DispositionDelaySeconds),
            FailAfterCommitRate = Math.Clamp(p.FailAfterCommitRate ?? c.FailAfterCommitRate, 0, 1),
        };
    }

    public bool TryTakeToken(string service, double ratePerSecond) =>
        buckets.GetOrAdd(service, _ => new TokenBucket()).TryTake(ratePerSecond);

    private sealed class TokenBucket
    {
        private readonly Lock gate = new();
        private double tokens;
        private DateTime last = DateTime.UtcNow;

        public bool TryTake(double rate)
        {
            lock (gate)
            {
                var now = DateTime.UtcNow;
                tokens = Math.Min(rate, tokens + ((now - last).TotalSeconds * rate)); // burst = 1s worth
                last = now;
                if (tokens >= 1)
                {
                    tokens -= 1;
                    return true;
                }

                return false;
            }
        }
    }
}

/// <summary>Applies the configured faults to requests for /files, /accounts, /dmv, /gateway, /invoicing, /iop.</summary>
public sealed class ChaosMiddleware(RequestDelegate next, ChaosRegistry chaos, ILogger<ChaosMiddleware> logger)
{
    public async Task InvokeAsync(HttpContext ctx)
    {
        var segment = ctx.Request.Path.Value?.Split('/', StringSplitOptions.RemoveEmptyEntries).FirstOrDefault();
        if (segment is null || segment == "ledger" || !ChaosRegistry.Services.Contains(segment))
        {
            await next(ctx);
            return;
        }

        var cfg = chaos.Get(segment);
        var counters = chaos.Counters[segment];
        Interlocked.Increment(ref counters.Requests);

        if (cfg.LatencyMs > 0)
        {
            await Task.Delay(cfg.LatencyMs, ctx.RequestAborted);
        }

        if (cfg.InOutage)
        {
            Interlocked.Increment(ref counters.OutageRejections);
            var remaining = (int)Math.Ceiling((cfg.OutageUntil!.Value - DateTimeOffset.UtcNow).TotalSeconds);
            ctx.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
            ctx.Response.Headers.RetryAfter = Math.Max(1, remaining).ToString();
            await ctx.Response.WriteAsJsonAsync(new { error = $"{segment} is in a scheduled maintenance window", maintenanceUntil = cfg.OutageUntil });
            return;
        }

        if (cfg.RateLimitPerSecond > 0 && !chaos.TryTakeToken(segment, cfg.RateLimitPerSecond))
        {
            Interlocked.Increment(ref counters.RateLimited);
            ctx.Response.StatusCode = StatusCodes.Status429TooManyRequests;
            ctx.Response.Headers.RetryAfter = "1";
            await ctx.Response.WriteAsJsonAsync(new { error = $"{segment} rate limit of {cfg.RateLimitPerSecond}/s exceeded" });
            return;
        }

        if (cfg.ErrorRate > 0 && Random.Shared.NextDouble() < cfg.ErrorRate)
        {
            Interlocked.Increment(ref counters.InjectedErrors);
            logger.LogDebug("Injected 500 for {Path}", ctx.Request.Path);
            ctx.Response.StatusCode = StatusCodes.Status500InternalServerError;
            await ctx.Response.WriteAsJsonAsync(new { error = $"{segment}: injected transient failure" });
            return;
        }

        await next(ctx);
    }
}
