using System.Net;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Temporalio.Converters;
using Temporalio.Testing;
using TollProcessing.Core.Activities;
using TollProcessing.Core.Clients;
using TollProcessing.Core.Data;
using TollProcessing.Core.Ingest;
using TollProcessing.Core.Models;

namespace TollProcessing.Tests;

/// <summary>
/// Every heartbeat the staging activity sends before it stages rows must repeat the progress an earlier attempt saved.
/// The latest heartbeat is what the next attempt resumes from, so heartbeating 0 there made a third attempt restart
/// from row 0 whenever the second one failed before staging its first chunk (shown on the dev server before the fix).
/// The rows weren't duplicated (inserts are idempotent), but every one was inserted again.
/// </summary>
public class StagingHeartbeatTests
{
    private const string ValidBatch = """
        <?xml version="1.0" encoding="utf-8"?>
        <TollBatch xmlns="urn:cta:toll-batch:v1" schemaVersion="1.0" batchId="PLZ01-1" plazaId="PLZ01" createdUtc="2026-12-01T00:00:00Z">
          <Transactions>
            <Txn id="PLZ01-1-000001" seq="1" lane="1" ts="2026-12-01T00:00:00Z" vehicleClass="2" amountCents="275">
              <Transponder agency="CTA" id="CTA-0000001"/>
            </Txn>
          </Transactions>
          <Trailer count="1" totalAmountCents="275"/>
        </TollBatch>
        """;

    private sealed class FileBytes(byte[] content) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct) =>
            Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent(content) });
    }

    /// <summary>Thrown by the heartbeat callback to stop the activity at its first heartbeat, before it needs Postgres.</summary>
    private sealed class StopAtFirstHeartbeat : Exception;

    private static ActivityEnvironment Attempt(int? saved, Action<object?> heartbeat) => new()
    {
        Info = ActivityEnvironment.DefaultInfo with
        {
            HeartbeatDetails = saved is { } rows ? [DataConverter.Default.PayloadConverter.ToPayload(rows)] : [],
            StartToCloseTimeout = TimeSpan.FromMinutes(10), // ActivityProfiles.Staging
            HeartbeatTimeout = TimeSpan.FromSeconds(30),
            ScheduleToCloseTimeout = null,
            StartedTime = DateTime.UtcNow,
            ScheduledTime = DateTime.UtcNow,
        },
        Heartbeater = details => heartbeat(Assert.Single(details)),
    };

    private static IngestActivities Staging(byte[] file, NpgsqlDataSource db) => new(
        new FileServiceClient(new HttpClient(new FileBytes(file)) { BaseAddress = new Uri("http://files.test/") }),
        new BatchRepository(db),
        NullLogger<IngestActivities>.Instance);

    [Theory]
    [InlineData(45_000)] // a retry after an attempt that staged 45,000 rows and then died
    [InlineData(null)] // the first attempt: nothing saved yet
    public async Task First_heartbeat_repeats_the_progress_an_earlier_attempt_saved(int? saved)
    {
        var heartbeats = new List<object?>();
        var env = Attempt(saved, details =>
        {
            heartbeats.Add(details);
            throw new StopAtFirstHeartbeat();
        });
        await using var db = NpgsqlDataSource.Create("Host=unused.invalid"); // never opened

        await Assert.ThrowsAsync<StopAtFirstHeartbeat>(() =>
            env.RunAsync(() => Staging("<TollBatch/>"u8.ToArray(), db).StageBatchFileAsync(new StageBatchRequest("TXN_BIG.xml", new string('e', 64)))));

        Assert.Equal<object?>(saved ?? 0, Assert.Single(heartbeats));
    }

    [Fact]
    public async Task Heartbeats_during_the_download_and_after_the_parse_all_keep_the_saved_progress()
    {
        var heartbeats = new List<object?>();
        var file = Encoding.UTF8.GetBytes(ValidBatch);
        await using var db = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1"); // refused: the activity stops at the claim

        await Assert.ThrowsAnyAsync<NpgsqlException>(() => Attempt(45_000, heartbeats.Add).RunAsync(() =>
            Staging(file, db).StageBatchFileAsync(new StageBatchRequest("TXN_BIG.xml", BatchFileParser.Sha256Hex(file)))));

        Assert.Equal<object?>([45_000, 45_000], heartbeats); // one per read of the (small) download, one after the parse
    }
}
