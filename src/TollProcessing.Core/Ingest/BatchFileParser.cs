using System.Globalization;
using System.Security.Cryptography;
using System.Xml;
using System.Xml.Linq;
using System.Xml.Schema;
using TollProcessing.Core.Models;

namespace TollProcessing.Core.Ingest;

public sealed class BatchValidationException(string message) : Exception(message);

public sealed record ParsedBatch(string BatchId, string PlazaId, DateTimeOffset CreatedUtc, long TotalAmountCents, IReadOnlyList<TollTransaction> Transactions);

/// <summary>
/// Validates and parses a batch file. Three independent integrity gates:
///  1. SHA-256 of the bytes must equal the producer's sidecar (catches truncation / transport corruption).
///  2. XSD validation (catches structurally wrong files, and a root in another namespace or schema version).
///     DTDs are prohibited (XXE hardening).
///  3. Semantic checks: trailer count + total, seq continuity, unique ids (catches "valid XML, wrong data").
/// </summary>
public static class BatchFileParser
{
    public const string Namespace = "urn:cta:toll-batch:v1";
    private static readonly XNamespace Ns = Namespace;
    private static readonly Lazy<XmlSchemaSet> Schemas = new(LoadSchemas);

    public static string Sha256Hex(ReadOnlySpan<byte> bytes) => Convert.ToHexStringLower(SHA256.HashData(bytes));

    public static ParsedBatch Parse(byte[] content)
    {
        var settings = new XmlReaderSettings
        {
            DtdProcessing = DtdProcessing.Prohibit,
            XmlResolver = null,
            ValidationType = ValidationType.Schema,
            Schemas = Schemas.Value,
        };
        // Content the schema set has no declaration for (e.g. a root in another namespace) is validated laxly:
        // skipped, with only a warning. Report warnings too, so the handler below treats them as failures.
        settings.ValidationFlags |= XmlSchemaValidationFlags.ReportValidationWarnings;
        var errors = new List<string>();
        settings.ValidationEventHandler += (_, e) =>
        {
            if (errors.Count < 5) errors.Add($"line {e.Exception?.LineNumber}: {e.Message}");
        };

        XDocument doc;
        try
        {
            using var stream = new MemoryStream(content, writable: false);
            using var reader = XmlReader.Create(stream, settings);
            doc = XDocument.Load(reader, LoadOptions.SetLineInfo);
        }
        catch (XmlException ex)
        {
            throw new BatchValidationException($"Malformed XML: {ex.Message}");
        }

        // Checked before the schema errors so a different format or schema version gets a clear message.
        var expectedRoot = Ns + "TollBatch";
        if (doc.Root!.Name != expectedRoot)
        {
            throw new BatchValidationException($"Unexpected root element {doc.Root.Name}; expected {expectedRoot} (wrong file format or schema version)");
        }

        if (errors.Count > 0)
        {
            throw new BatchValidationException("Schema validation failed: " + string.Join("; ", errors));
        }

        var root = doc.Root!;
        var batchId = (string)root.Attribute("batchId")!;
        var plazaId = (string)root.Attribute("plazaId")!;
        var created = DateTimeOffset.Parse((string)root.Attribute("createdUtc")!, CultureInfo.InvariantCulture);

        var txns = new List<TollTransaction>();
        var ids = new HashSet<string>(StringComparer.Ordinal);
        foreach (var t in root.Element(Ns + "Transactions")!.Elements(Ns + "Txn"))
        {
            var id = (string)t.Attribute("id")!;
            var seq = (int)t.Attribute("seq")!;
            if (!id.StartsWith(batchId + "-", StringComparison.Ordinal))
            {
                throw new BatchValidationException($"Transaction {id} does not belong to batch {batchId}");
            }

            if (!ids.Add(id))
            {
                throw new BatchValidationException($"Duplicate transaction id {id} inside batch");
            }

            if (seq != txns.Count + 1)
            {
                throw new BatchValidationException($"Sequence gap at {id}: expected seq {txns.Count + 1}, got {seq}");
            }

            var tag = t.Element(Ns + "Transponder");
            var plate = t.Element(Ns + "Plate");
            if (tag is null && plate is null)
            {
                throw new BatchValidationException($"Transaction {id} has neither a transponder nor a plate read");
            }

            txns.Add(new TollTransaction(
                TransactionId: id,
                BatchId: batchId,
                Seq: seq,
                PlazaId: plazaId,
                Lane: (int)t.Attribute("lane")!,
                OccurredAt: DateTimeOffset.Parse((string)t.Attribute("ts")!, CultureInfo.InvariantCulture),
                VehicleClass: (int)t.Attribute("vehicleClass")!,
                AmountCents: (long)t.Attribute("amountCents")!,
                TransponderId: (string?)tag?.Attribute("id"),
                TransponderAgency: (string?)tag?.Attribute("agency"),
                PlateNumber: (string?)plate?.Attribute("number"),
                PlateState: (string?)plate?.Attribute("state"),
                PlateConfidence: plate is null ? null : (double)plate.Attribute("confidence")!,
                ImageRef: (string?)plate?.Attribute("imageRef")));
        }

        var trailer = root.Element(Ns + "Trailer")!;
        var declaredCount = (int)trailer.Attribute("count")!;
        var declaredTotal = (long)trailer.Attribute("totalAmountCents")!;
        var actualTotal = txns.Sum(x => x.AmountCents);
        if (declaredCount != txns.Count)
        {
            throw new BatchValidationException($"Trailer count {declaredCount} != {txns.Count} transactions in file");
        }

        if (declaredTotal != actualTotal)
        {
            throw new BatchValidationException($"Trailer total {declaredTotal} != computed total {actualTotal}");
        }

        return new ParsedBatch(batchId, plazaId, created, actualTotal, txns);
    }

    private static XmlSchemaSet LoadSchemas()
    {
        using var stream = typeof(BatchFileParser).Assembly.GetManifestResourceStream("TollBatch.xsd")
            ?? throw new InvalidOperationException("Embedded TollBatch.xsd not found");
        var set = new XmlSchemaSet { XmlResolver = null };
        using var reader = XmlReader.Create(stream, new XmlReaderSettings { DtdProcessing = DtdProcessing.Prohibit, XmlResolver = null });
        set.Add(Namespace, reader);
        set.Compile();
        return set;
    }
}
