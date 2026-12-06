using System.Security.Cryptography;
using System.Text;
using System.Xml.Linq;

namespace TollProcessing.MockServices;

public sealed record ReadyFileDto(string FileName, long SizeBytes, string DeclaredSha256, DateTimeOffset LastModified);

public sealed record MoveRequest(string FileName, string From, string To);

/// <summary>
/// Options for generating batch files. Corrupt: checksum | truncated | schema | trailer.
/// Duplicate (re-uses the most recently generated good file): renamed | same | conflict.
/// </summary>
public sealed record DropRequest(
    int Files = 1,
    int TxnsPerFile = 100,
    string? Plaza = null,
    double LocalPct = 0.6,
    double InteropPct = 0.2,
    double LowConfidencePct = 0.3,
    string? Corrupt = null,
    string? Duplicate = null);

/// <summary>
/// Simulated "FTP" batch file service: folders on a volume, XML files plus a .sha256 sidecar written LAST
/// (the sidecar is the producer's "file complete" marker - consumers never pick up half-written files).
/// </summary>
public sealed class FileStore
{
    public static readonly string[] Folders = ["incoming", "archive", "quarantine", "duplicates"];
    private static readonly XNamespace Ns = "urn:cta:toll-batch:v1";
    private static readonly string[] Plazas = ["PLZ01", "PLZ04", "PLZ07", "PLZ12"];
    private static readonly char[] OcrConfusions = ['8', 'B', '0', 'O', '1', 'I', '5', 'S', '2', 'Z'];

    private readonly string root;
    private readonly Lock gate = new();
    private (string Name, byte[] Content)? lastGood;

    public FileStore(IConfiguration config)
    {
        root = config["DATA_DIR"] ?? Path.Combine(AppContext.BaseDirectory, "data");
        foreach (var f in Folders)
        {
            Directory.CreateDirectory(Path.Combine(root, f));
        }
    }

    public bool IsValidFolder(string folder) => Folders.Contains(folder);

    public IReadOnlyList<ReadyFileDto> ListReady(string folder, int max) =>
        new DirectoryInfo(Path.Combine(root, folder)).GetFiles("*.xml")
            .Where(f => File.Exists(f.FullName + ".sha256"))
            .OrderBy(f => f.LastWriteTimeUtc)
            .Take(max)
            .Select(f => new ReadyFileDto(f.Name, f.Length, File.ReadAllText(f.FullName + ".sha256").Split(' ', 2)[0].Trim(), f.LastWriteTimeUtc))
            .ToList();

    public object Summary() => Folders.ToDictionary(
        f => f,
        f => new DirectoryInfo(Path.Combine(root, f)).GetFiles("*.xml").OrderByDescending(x => x.LastWriteTimeUtc).Select(x => x.Name).Take(25).ToList());

    public string? PathOf(string folder, string name)
    {
        var path = Path.Combine(root, folder, Path.GetFileName(name));
        return File.Exists(path) ? path : null;
    }

    /// <summary>Idempotent move: OK if already at the destination.</summary>
    public bool Move(MoveRequest m)
    {
        var name = Path.GetFileName(m.FileName);
        var src = Path.Combine(root, m.From, name);
        var dst = Path.Combine(root, m.To, name);
        lock (gate)
        {
            if (!File.Exists(src))
            {
                return File.Exists(dst);
            }

            File.Move(src, dst, overwrite: true);
            if (File.Exists(src + ".sha256"))
            {
                File.Move(src + ".sha256", dst + ".sha256", overwrite: true);
            }

            return true;
        }
    }

    public List<string> Drop(DropRequest req)
    {
        var dropped = new List<string>();
        if (req.Duplicate is { } dup)
        {
            dropped.Add(DropDuplicate(dup));
            return dropped;
        }

        for (var i = 0; i < Math.Max(1, req.Files); i++)
        {
            var plaza = req.Plaza ?? Plazas[Random.Shared.Next(Plazas.Length)];
            var (name, content) = Generate(plaza, Math.Clamp(req.TxnsPerFile, 1, 50_000), req);
            if (req.Corrupt is { } mode)
            {
                WriteCorrupt(name, content, mode);
            }
            else
            {
                Write(name, content, Sha(content));
                lastGood = (name, content);
            }

            dropped.Add(name);
        }

        return dropped;
    }

    private string DropDuplicate(string mode)
    {
        var (name, content) = lastGood ?? throw new InvalidOperationException("Drop at least one good file before generating a duplicate.");
        switch (mode)
        {
            case "renamed":
                var renamed = name.Replace(".xml", $"_RESEND{Random.Shared.Next(100, 999)}.xml");
                Write(renamed, content, Sha(content));
                return renamed;
            case "same":
                Write(name, content, Sha(content));
                return name;
            case "conflict":
                // Same batchId, different content (e.g. plaza re-generated the batch): must NOT be auto-processed.
                var doc = XDocument.Parse(Encoding.UTF8.GetString(content));
                var firstTxn = doc.Root!.Element(Ns + "Transactions")!.Elements(Ns + "Txn").First();
                firstTxn.SetAttributeValue("lane", (int)firstTxn.Attribute("lane")! + 1);
                var changed = Encoding.UTF8.GetBytes(doc.Declaration + "\n" + doc.Root);
                var conflictName = name.Replace(".xml", "_REGEN.xml");
                Write(conflictName, changed, Sha(changed));
                return conflictName;
            default:
                throw new ArgumentException($"Unknown duplicate mode '{mode}' (renamed|same|conflict)");
        }
    }

    private void WriteCorrupt(string name, byte[] content, string mode)
    {
        switch (mode)
        {
            case "checksum": // bit rot / bad transfer: bytes changed after the sidecar was computed
                var flipped = (byte[])content.Clone();
                var idx = Array.IndexOf(flipped, (byte)'5', flipped.Length / 2);
                flipped[idx < 0 ? flipped.Length / 2 : idx] ^= 0x01;
                Write(name, flipped, Sha(content));
                break;
            case "truncated": // upload died part-way, but the sidecar for the full file exists
                Write(name, content[..(int)(content.Length * 0.7)], Sha(content));
                break;
            case "schema": // checksum fine, structure wrong
                var bad = Encoding.UTF8.GetBytes(Encoding.UTF8.GetString(content).Replace(" amountCents=\"", " amount=\""));
                Write(name, bad, Sha(bad));
                break;
            case "trailer": // checksum + schema fine, data wrong (records missing)
                var doc = XDocument.Parse(Encoding.UTF8.GetString(content));
                var trailer = doc.Root!.Element(Ns + "Trailer")!;
                trailer.SetAttributeValue("count", (int)trailer.Attribute("count")! + 3);
                var wrong = Encoding.UTF8.GetBytes(doc.Declaration + "\n" + doc.Root);
                Write(name, wrong, Sha(wrong));
                break;
            default:
                throw new ArgumentException($"Unknown corruption mode '{mode}' (checksum|truncated|schema|trailer)");
        }
    }

    /// <summary>Atomic publish: write temp → rename → write sidecar last.</summary>
    private void Write(string name, byte[] content, string sha)
    {
        var dir = Path.Combine(root, "incoming");
        var tmp = Path.Combine(dir, $".{name}.part");
        File.WriteAllBytes(tmp, content);
        File.Move(tmp, Path.Combine(dir, name), overwrite: true);
        File.WriteAllText(Path.Combine(dir, name + ".sha256"), $"{sha}  {name}\n");
    }

    private static string Sha(byte[] b) => Convert.ToHexStringLower(SHA256.HashData(b));

    private static (string Name, byte[] Content) Generate(string plaza, int count, DropRequest req)
    {
        var now = DateTime.UtcNow;
        var suffix = Convert.ToHexString(RandomNumberGenerator.GetBytes(2));
        var batchId = $"{plaza}-{now:yyyyMMddHHmmss}-{suffix}";
        var r = new Random(SyntheticData.StableHash(batchId));
        var txns = new XElement(Ns + "Transactions");
        long total = 0;

        for (var i = 1; i <= count; i++)
        {
            var vehicleClass = r.NextDouble() < 0.85 ? 2 : r.NextDouble() < 0.7 ? 3 : 5;
            var amount = vehicleClass switch { 2 => 275, 3 => 550, _ => 1100 };
            total += amount;
            var txn = new XElement(Ns + "Txn",
                new XAttribute("id", $"{batchId}-{i:D6}"),
                new XAttribute("seq", i),
                new XAttribute("lane", r.Next(1, 7)),
                new XAttribute("ts", now.AddSeconds(-r.Next(60, 3600)).ToString("yyyy-MM-ddTHH:mm:ssZ")),
                new XAttribute("vehicleClass", vehicleClass),
                new XAttribute("amountCents", amount));

            var roll = r.NextDouble();
            if (roll < req.LocalPct)
            {
                // Local tag; ~3% are not on any account (closed/stolen tag) → plate fallback.
                var n = r.NextDouble() < 0.03 ? SyntheticData.AccountCount + r.Next(1, 9999) : r.Next(1, SyntheticData.AccountCount + 1);
                txn.Add(new XElement(Ns + "Transponder", new XAttribute("agency", "CTA"), new XAttribute("id", SyntheticData.TransponderFor(n))));
                var (state, plate) = n <= SyntheticData.AccountCount ? SyntheticData.PlateFor(n) : SyntheticData.UnregisteredPlate(r);
                txn.Add(PlateElement(state, plate, plate, 0.95 + (r.NextDouble() * 0.04)));
            }
            else if (roll < req.LocalPct + req.InteropPct)
            {
                var agency = SyntheticData.InteropAgencies[r.Next(SyntheticData.InteropAgencies.Length)];
                txn.Add(new XElement(Ns + "Transponder", new XAttribute("agency", agency), new XAttribute("id", $"{agency}-{r.Next(1, 9_999_999):D7}")));
                var (state, plate) = SyntheticData.UnregisteredPlate(r); // out-of-area vehicle: not a local account
                txn.Add(PlateElement(state, plate, plate, 0.93 + (r.NextDouble() * 0.06)));
            }
            else
            {
                // Plate only. ~55% belong to a local account, the rest go to the DMV.
                var (state, truePlate) = r.NextDouble() < 0.55
                    ? SyntheticData.PlateFor(r.Next(1, SyntheticData.AccountCount + 1))
                    : SyntheticData.UnregisteredPlate(r);
                if (r.NextDouble() < req.LowConfidencePct)
                {
                    // OCR misread one character; the image (rendered from imageRef) shows the truth.
                    var chars = truePlate.ToCharArray();
                    var pos = r.Next(chars.Length);
                    var replacement = OcrConfusions[r.Next(OcrConfusions.Length)];
                    chars[pos] = replacement == chars[pos] ? (char.IsDigit(chars[pos]) ? 'B' : '8') : replacement;
                    txn.Add(PlateElement(state, new string(chars), truePlate, 0.55 + (r.NextDouble() * 0.28)));
                }
                else
                {
                    txn.Add(PlateElement(state, truePlate, truePlate, 0.90 + (r.NextDouble() * 0.09)));
                }
            }

            txns.Add(txn);
        }

        var doc = new XDocument(
            new XDeclaration("1.0", "utf-8", null),
            new XElement(Ns + "TollBatch",
                new XAttribute("schemaVersion", "1.0"),
                new XAttribute("batchId", batchId),
                new XAttribute("plazaId", plaza),
                new XAttribute("createdUtc", now.ToString("yyyy-MM-ddTHH:mm:ssZ")),
                txns,
                new XElement(Ns + "Trailer", new XAttribute("count", count), new XAttribute("totalAmountCents", total))));
        var bytes = Encoding.UTF8.GetBytes(doc.Declaration + "\n" + doc.Root);
        return ($"TXN_{plaza}_{now:yyyyMMddHHmmss}_{suffix}.xml", bytes);
    }

    private static XElement PlateElement(string state, string ocrPlate, string truePlate, double confidence) =>
        new(Ns + "Plate",
            new XAttribute("state", state),
            new XAttribute("number", ocrPlate),
            new XAttribute("confidence", Math.Round(confidence, 3)),
            new XAttribute("imageRef", PlateImage.RefFor(state, truePlate)));
}
