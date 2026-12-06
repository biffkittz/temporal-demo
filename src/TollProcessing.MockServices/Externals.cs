using System.Collections.Concurrent;

namespace TollProcessing.MockServices;

public sealed record ChargeBody(string AccountId, string PaymentToken, long AmountCents, string Description);

public sealed record Charge(string ChargeId, string IdempotencyKey, string AccountId, long AmountCents, bool Approved, string? DeclineCode, DateTimeOffset CreatedAt)
{
    public int Replays;
}

public sealed record InvoiceBody(string IdempotencyKey, string TransactionId, string? AccountId, string BillToName, string BillToAddress, string? Email, long AmountCents, string Description);

public sealed record Invoice(string InvoiceId, string IdempotencyKey, string TransactionId, string BillToName, long AmountCents, DateTimeOffset CreatedAt)
{
    public int Replays;
}

public sealed record IopBody(string TransactionId, string HomeAgency, string TransponderId, string PlazaId, DateTimeOffset OccurredAt, long AmountCents);

public sealed record IopRecord(string SubmissionId, string TransactionId, string HomeAgency, long AmountCents, DateTimeOffset SubmittedAt, DateTimeOffset ReadyAt, string FinalStatus, string? Reason)
{
    public int Replays;
}

/// <summary>
/// State of the simulated external systems. Each one honours idempotency keys the way a real payment gateway
/// (Idempotency-Key header) / invoicing API / clearing hub would. Every change is appended to a small JSONL
/// journal on the mock's volume so records survive restarts - like a real gateway's - and is kept separate
/// from the toll authority's Postgres on purpose: stopping OUR database must not "roll back" money the
/// gateway already moved.
/// </summary>
public sealed class ExternalState
{
    private readonly Journal<Charge> chargeJournal;
    private readonly Journal<Invoice> invoiceJournal;
    private readonly Journal<IopRecord> iopJournal;

    public ExternalState(IConfiguration config)
    {
        var dir = config["STATE_DIR"] ?? Path.Combine(Path.GetDirectoryName((config["DATA_DIR"] ?? AppContext.BaseDirectory).TrimEnd('/'))!, "externals");
        chargeJournal = new Journal<Charge>(dir, "gateway-charges");
        invoiceJournal = new Journal<Invoice>(dir, "invoices");
        iopJournal = new Journal<IopRecord>(dir, "iop-submissions");
        foreach (var c in chargeJournal.Load()) Charges[c.IdempotencyKey] = c;
        foreach (var i in invoiceJournal.Load()) Invoices[i.IdempotencyKey] = i;
        foreach (var r in iopJournal.Load())
        {
            IopByTxn[r.TransactionId] = r;
            IopBySubmission[r.SubmissionId] = r;
        }
    }

    public ConcurrentDictionary<string, Charge> Charges { get; } = new();

    public ConcurrentDictionary<string, Invoice> Invoices { get; } = new();

    public ConcurrentDictionary<string, IopRecord> IopByTxn { get; } = new();

    public ConcurrentDictionary<string, IopRecord> IopBySubmission { get; } = new();

    public (Charge Charge, bool Replayed) Charge(string key, ChargeBody body)
    {
        var decline = body.PaymentToken switch
        {
            var t when t.StartsWith("tok_expired", StringComparison.Ordinal) => "expired_card",
            var t when t.StartsWith("tok_nsf", StringComparison.Ordinal) => "insufficient_funds",
            _ => null,
        };
        var candidate = new Charge($"ch_{Guid.NewGuid():N}"[..19], key, body.AccountId, body.AmountCents, decline is null, decline, DateTimeOffset.UtcNow);
        var stored = Charges.GetOrAdd(key, candidate);
        var replayed = !ReferenceEquals(stored, candidate);
        if (replayed)
        {
            Interlocked.Increment(ref stored.Replays);
        }

        chargeJournal.Append(stored);
        return (stored, replayed);
    }

    public (Invoice Invoice, bool Replayed) Invoice(string key, InvoiceBody body)
    {
        var candidate = new Invoice($"INV-{SyntheticData.StableHash(key):D10}", key, body.TransactionId, body.BillToName, body.AmountCents, DateTimeOffset.UtcNow);
        var stored = Invoices.GetOrAdd(key, candidate);
        var replayed = !ReferenceEquals(stored, candidate);
        if (replayed)
        {
            Interlocked.Increment(ref stored.Replays);
        }

        invoiceJournal.Append(stored);
        return (stored, replayed);
    }

    public (IopRecord Record, bool Replayed) SubmitIop(IopBody body, int dispositionDelaySeconds)
    {
        var h = SyntheticData.StableHash(body.TransactionId);
        var rejected = h % 10 == 0; // ~10% rejected by the home agency (invalid/inactive tag)
        var now = DateTimeOffset.UtcNow;
        var candidate = new IopRecord($"IOP-{h:D10}", body.TransactionId, body.HomeAgency, body.AmountCents, now, now.AddSeconds(dispositionDelaySeconds),
            rejected ? "Rejected" : "Accepted", rejected ? "Tag not valid at home agency" : null);
        var stored = IopByTxn.GetOrAdd(body.TransactionId, candidate);
        var replayed = !ReferenceEquals(stored, candidate);
        if (replayed)
        {
            Interlocked.Increment(ref stored.Replays);
        }
        else
        {
            IopBySubmission[stored.SubmissionId] = stored;
        }

        iopJournal.Append(stored);
        return (stored, replayed);
    }

    public object Stats() => new
    {
        gateway = new
        {
            charges = Charges.Count,
            approved = Charges.Values.Count(c => c.Approved),
            declined = Charges.Values.Count(c => !c.Approved),
            approvedAmountCents = Charges.Values.Where(c => c.Approved).Sum(c => c.AmountCents),
            idempotentReplays = Charges.Values.Sum(c => c.Replays),
        },
        invoicing = new
        {
            invoices = Invoices.Count,
            amountCents = Invoices.Values.Sum(i => i.AmountCents),
            idempotentReplays = Invoices.Values.Sum(i => i.Replays),
        },
        iop = new
        {
            submissions = IopByTxn.Count,
            pending = IopByTxn.Values.Count(r => r.ReadyAt > DateTimeOffset.UtcNow),
            accepted = IopByTxn.Values.Count(r => r.FinalStatus == "Accepted" && r.ReadyAt <= DateTimeOffset.UtcNow),
            rejected = IopByTxn.Values.Count(r => r.FinalStatus == "Rejected" && r.ReadyAt <= DateTimeOffset.UtcNow),
            idempotentReplays = IopByTxn.Values.Sum(r => r.Replays),
        },
    };
}

/// <summary>Append-only JSONL journal; on load the last line per key wins (so replay counters persist too).</summary>
public sealed class Journal<T>(string dir, string name)
{
    private static readonly System.Text.Json.JsonSerializerOptions Options = new() { IncludeFields = true };
    private readonly string path = Path.Combine(Directory.CreateDirectory(dir).FullName, name + ".jsonl");
    private readonly Lock gate = new();

    public void Append(T record)
    {
        var line = System.Text.Json.JsonSerializer.Serialize(record, Options) + "\n";
        lock (gate)
        {
            File.AppendAllText(path, line);
        }
    }

    public IEnumerable<T> Load() =>
        File.Exists(path)
            ? File.ReadLines(path).Where(l => l.Length > 0).Select(l => System.Text.Json.JsonSerializer.Deserialize<T>(l, Options)!)
            : [];
}
