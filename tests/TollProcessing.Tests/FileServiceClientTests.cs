using System.Diagnostics;
using System.Net;
using Temporalio.Testing;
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
        Assert.Null(await Client(HttpStatusCode.NotFound).DownloadAsync("incoming", "TXN_A.xml", _ => { }, CancellationToken.None));

    [Fact]
    public async Task Move_of_a_file_in_neither_folder_returns_false_instead_of_a_retryable_error() =>
        Assert.False(await Client(HttpStatusCode.NotFound).MoveAsync("TXN_A.xml", "incoming", "archive", CancellationToken.None));

    [Fact]
    public async Task Other_file_service_failures_are_still_retried() =>
        await Assert.ThrowsAsync<HttpRequestException>(() =>
            Client(HttpStatusCode.InternalServerError).DownloadAsync("incoming", "TXN_A.xml", _ => { }, CancellationToken.None));
}

/// <summary>
/// The batch-file download streams and heartbeats as it goes. Before, the whole body had to arrive within one heartbeat
/// timeout of the attempt starting (the staging activity's first heartbeat came after the download), so an end-of-day
/// file over a slow link (13.6 MB needs ~0.5 MB/s to arrive in 30 s) timed out on every attempt and retried forever.
/// Here the heartbeat timeout is 1 s: each read gets 0.9 s.
/// </summary>
public class StreamingDownloadTests
{
    private const int Chunk = 1024;

    private static ActivityEnvironment InActivity(TimeSpan startToClose) => new()
    {
        Info = ActivityEnvironment.DefaultInfo with
        {
            StartToCloseTimeout = startToClose,
            ScheduleToCloseTimeout = null, // DefaultInfo has 1s, from 1970
            HeartbeatTimeout = TimeSpan.FromSeconds(1),
            StartedTime = DateTime.UtcNow,
            ScheduledTime = DateTime.UtcNow,
        },
    };

    /// <summary>Through the real AttemptDeadlineHandler, as the worker wires it.</summary>
    private static FileServiceClient Client(Stream body) =>
        new(new HttpClient(new AttemptDeadlineHandler { InnerHandler = new Serve(body) }) { BaseAddress = new Uri("http://files.test/files/") });

    [Fact(Timeout = 15_000)]
    public async Task Slow_download_that_keeps_moving_outlives_the_heartbeat_timeout()
    {
        var progress = new List<long>();
        var sw = Stopwatch.StartNew();

        var content = await InActivity(TimeSpan.FromSeconds(30)).RunAsync(() =>
            Client(new Trickle(chunks: 8, every: TimeSpan.FromMilliseconds(300))).DownloadAsync("incoming", "TXN_EOD.xml", progress.Add, CancellationToken.None));

        Assert.True(sw.Elapsed > TimeSpan.FromSeconds(2), $"took {sw.Elapsed}: should have outlasted the 1s heartbeat timeout");
        Assert.Equal(8 * Chunk, content!.Length);
        Assert.Equal(Enumerable.Range(1, 8).Select(i => (long)i * Chunk), progress); // one callback (heartbeat) per read
    }

    [Fact(Timeout = 15_000)]
    public async Task Download_that_stalls_fails_within_a_heartbeat_timeout_of_its_last_bytes()
    {
        var sw = Stopwatch.StartNew();

        var ex = await InActivity(TimeSpan.FromSeconds(30)).RunAsync(() => Assert.ThrowsAsync<TimeoutException>(() =>
            Client(new Trickle(chunks: 2, every: TimeSpan.FromMilliseconds(300), thenStall: true)).DownloadAsync("incoming", "TXN_EOD.xml", _ => { }, CancellationToken.None)));

        // Last bytes at ~0.6 s, then 0.9 s of nothing. Not the 30 s StartToClose.
        Assert.InRange(sw.Elapsed, TimeSpan.FromSeconds(1.3), TimeSpan.FromSeconds(3));
        Assert.Contains("files.test/files/incoming", ex.Message);
        Assert.Contains($"{2048:N0} bytes received", ex.Message);
    }

    [Fact(Timeout = 15_000)]
    public async Task Download_still_ends_before_the_attempts_StartToClose()
    {
        var sw = Stopwatch.StartNew();

        await InActivity(TimeSpan.FromSeconds(2)).RunAsync(() => Assert.ThrowsAsync<TimeoutException>(() =>
            Client(new Trickle(chunks: 50, every: TimeSpan.FromMilliseconds(200))).DownloadAsync("incoming", "TXN_EOD.xml", _ => { }, CancellationToken.None)));

        Assert.InRange(sw.Elapsed, TimeSpan.FromSeconds(1.5), TimeSpan.FromSeconds(2)); // 2s - 10% margin
    }

    private sealed class Serve(Stream body) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct) =>
            Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK) { Content = new StreamContent(body), RequestMessage = request });
    }

    /// <summary>A slow link: one 1 KiB chunk every <paramref name="every"/>, then the end (or nothing, ever).</summary>
    private sealed class Trickle(int chunks, TimeSpan every, bool thenStall = false) : Stream
    {
        private int sent;

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (sent == chunks)
            {
                if (!thenStall)
                {
                    return 0;
                }

                await Task.Delay(Timeout.Infinite, cancellationToken);
            }

            await Task.Delay(every, cancellationToken);
            sent++;
            buffer.Span[..Chunk].Fill((byte)'x');
            return Chunk;
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
