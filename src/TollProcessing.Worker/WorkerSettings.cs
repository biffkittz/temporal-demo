using System.Globalization;

namespace TollProcessing.Worker;

/// <summary>All configuration comes from environment variables (12-factor; set in docker-compose.yml).</summary>
public sealed record WorkerSettings(
    IReadOnlySet<string> Roles,
    string TemporalAddress,
    string Namespace,
    string PostgresConnection,
    string MockServicesUrl,
    string MetricsBindAddress,
    string ProcessingProfile,
    bool DemoFaults)
{
    public static WorkerSettings FromEnvironment() => new(
        Roles: (Env("WORKER_ROLE") ?? "all").Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(r => r.ToLowerInvariant()).ToHashSet(),
        TemporalAddress: Env("TEMPORAL_ADDRESS") ?? "localhost:7233",
        Namespace: Env("TEMPORAL_NAMESPACE") ?? "default",
        PostgresConnection: Env("POSTGRES_CONNECTION") ?? "Host=localhost;Port=5432;Database=toll;Username=toll;Password=toll",
        MockServicesUrl: Env("MOCK_SERVICES_URL") ?? "http://localhost:8081",
        MetricsBindAddress: Env("METRICS_BIND_ADDRESS") ?? "0.0.0.0:9464",
        ProcessingProfile: Env("PROCESSING_PROFILE") ?? "demo",
        DemoFaults: string.Equals(Env("DEMO_FAULTS"), "true", StringComparison.OrdinalIgnoreCase)); // fault injection into our own code: demo only

    public int Int(string name, int fallback) =>
        int.TryParse(Env(name), NumberStyles.Integer, CultureInfo.InvariantCulture, out var v) ? v : fallback;

    public double Double(string name, double fallback) =>
        double.TryParse(Env(name), NumberStyles.Float, CultureInfo.InvariantCulture, out var v) ? v : fallback;

    private static string? Env(string name) => Environment.GetEnvironmentVariable(name) is { Length: > 0 } v ? v : null;
}
