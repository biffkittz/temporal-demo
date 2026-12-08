using System.Net;
using System.Net.Http.Json;
using TollProcessing.Core.Models;

namespace TollProcessing.Core.Clients;

/// <summary>Base URLs of the external systems. In the demo they all point at the mock-services container.</summary>
public sealed class ExternalServicesOptions
{
    public string FileServiceUrl { get; set; } = "http://localhost:8081/files/";
    public string AccountsUrl { get; set; } = "http://localhost:8081/accounts/";
    public string DmvUrl { get; set; } = "http://localhost:8081/dmv/";
    public string PaymentGatewayUrl { get; set; } = "http://localhost:8081/gateway/";
    public string InvoicingUrl { get; set; } = "http://localhost:8081/invoicing/";
    public string IopHubUrl { get; set; } = "http://localhost:8081/iop/";
    public string ChaosUrl { get; set; } = "http://localhost:8081/chaos/";

    public static ExternalServicesOptions FromBaseUrl(string baseUrl)
    {
        var b = baseUrl.TrimEnd('/');
        return new()
        {
            FileServiceUrl = $"{b}/files/",
            AccountsUrl = $"{b}/accounts/",
            DmvUrl = $"{b}/dmv/",
            PaymentGatewayUrl = $"{b}/gateway/",
            InvoicingUrl = $"{b}/invoicing/",
            IopHubUrl = $"{b}/iop/",
            ChaosUrl = $"{b}/chaos/",
        };
    }
}

/// <summary>The "FTP batch transaction XML file service" (simulated over HTTP for the demo).</summary>
public sealed class FileServiceClient(HttpClient http)
{
    private const string System = "Batch file service";

    public async Task<IReadOnlyList<ReadyFile>> ListReadyAsync(string folder, int max, CancellationToken ct)
    {
        using var response = await http.GetAsync($"{Uri.EscapeDataString(folder)}?max={max}", ct);
        return await ExternalHttp.ReadAsync<List<ReadyFile>>(response, System, ct);
    }

    /// <summary>
    /// The file's bytes, or null if it is not in the folder (HTTP 404). "Not there" is an answer, not a transient
    /// failure: retrying can't bring the file back, so the caller decides what it means.
    /// The body is streamed: <paramref name="onProgress"/> runs after every read with the bytes received so far and
    /// must heartbeat (see <see cref="AttemptDeadlineHandler.ReadBodyAsync"/>). A large file over a slow link can then
    /// take the whole attempt, instead of being cut off one heartbeat timeout after the download started.
    /// </summary>
    public async Task<byte[]?> DownloadAsync(string folder, string fileName, Action<long> onProgress, CancellationToken ct)
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, $"{Uri.EscapeDataString(folder)}/{Uri.EscapeDataString(fileName)}");
        request.Options.Set(AttemptDeadlineHandler.CallerStreamsBody, true);
        using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct);
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        await ExternalHttp.EnsureSuccessAsync(response, System, ct);
        return await AttemptDeadlineHandler.ReadBodyAsync(response, onProgress, ct);
    }

    /// <summary>
    /// Idempotent: true if the file was moved or is already in the destination folder. False (HTTP 404) if it is in
    /// neither folder, which no retry can fix.
    /// </summary>
    public async Task<bool> MoveAsync(string fileName, string from, string to, CancellationToken ct)
    {
        using var response = await http.PostAsJsonAsync("move", new { fileName, from, to }, ExternalHttp.Json, ct);
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            return false;
        }

        await ExternalHttp.EnsureSuccessAsync(response, System, ct);
        return true;
    }
}

public sealed class AccountsClient(HttpClient http)
{
    private const string System = "Accounts service";

    public Task<AccountInfo?> FindByTransponderAsync(string transponderId, CancellationToken ct) =>
        ExternalHttp.GetOrNullAsync<AccountInfo>(http, $"by-transponder/{Uri.EscapeDataString(transponderId)}", System, ct);

    public Task<AccountInfo?> FindByPlateAsync(string state, string plate, CancellationToken ct) =>
        ExternalHttp.GetOrNullAsync<AccountInfo>(http, $"by-plate/{Uri.EscapeDataString(state)}/{Uri.EscapeDataString(plate)}", System, ct);
}

public sealed class DmvClient(HttpClient http)
{
    private const string System = "DMV service";

    public Task<VehicleOwner?> FindOwnerAsync(string state, string plate, CancellationToken ct) =>
        ExternalHttp.GetOrNullAsync<VehicleOwner>(http, $"vehicles/{Uri.EscapeDataString(state)}/{Uri.EscapeDataString(plate)}", System, ct);
}

public sealed class PaymentGatewayClient(HttpClient http)
{
    private const string System = "Payment gateway";

    public Task<ChargeResult> ChargeAsync(ChargeRequest request, CancellationToken ct) =>
        ExternalHttp.PostAsync<ChargeResult>(
            http,
            "charges",
            new { request.AccountId, request.PaymentToken, request.AmountCents, request.Description },
            request.IdempotencyKey,
            System,
            ct);
}

public sealed class InvoicingClient(HttpClient http)
{
    private const string System = "Invoicing service";

    public Task<InvoiceResult> SendAsync(InvoiceRequest request, CancellationToken ct) =>
        ExternalHttp.PostAsync<InvoiceResult>(http, "invoices", request, request.IdempotencyKey, System, ct);
}

public sealed class IopHubClient(HttpClient http)
{
    private const string System = "IOP Hub";

    /// <summary>The hub de-duplicates on our transaction id, so re-submitting after a timeout is safe.</summary>
    public Task<IopSubmission> SubmitAsync(IopSubmitRequest request, CancellationToken ct) =>
        ExternalHttp.PostAsync<IopSubmission>(http, "transactions", request, request.TransactionId, System, ct);

    public async Task<IopDisposition> GetDispositionAsync(string submissionId, CancellationToken ct)
    {
        using var response = await http.GetAsync($"transactions/{Uri.EscapeDataString(submissionId)}/disposition", ct);
        return await ExternalHttp.ReadAsync<IopDisposition>(response, System, ct);
    }
}

/// <summary>
/// DEMO-ONLY: lets the control panel inject faults into code we own (the ledger activity), e.g. "crash after
/// the DB commit but before the activity reports success". Cached briefly; failures read as "no fault".
/// </summary>
public sealed class DemoFaultClient(HttpClient http)
{
    private DateTime fetchedAt = DateTime.MinValue;
    private double failAfterCommitRate;

    public async Task<double> GetLedgerFailAfterCommitRateAsync(CancellationToken ct)
    {
        if (DateTime.UtcNow - fetchedAt < TimeSpan.FromSeconds(2))
        {
            return failAfterCommitRate;
        }

        try
        {
            var cfg = await http.GetFromJsonAsync<LedgerChaos>("ledger", ExternalHttp.Json, ct);
            failAfterCommitRate = cfg?.FailAfterCommitRate ?? 0;
        }
        catch
        {
            failAfterCommitRate = 0;
        }

        fetchedAt = DateTime.UtcNow;
        return failAfterCommitRate;
    }

    private sealed record LedgerChaos(double FailAfterCommitRate);
}
