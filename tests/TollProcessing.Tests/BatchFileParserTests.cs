using System.Text;
using TollProcessing.Core.Ingest;

namespace TollProcessing.Tests;

public class BatchFileParserTests
{
    private static string Xml(int declaredCount = 2, long declaredTotal = 550, string amountAttr = "amountCents", string extra = "") => $"""
        <?xml version="1.0" encoding="utf-8"?>
        {extra}
        <TollBatch xmlns="urn:cta:toll-batch:v1" schemaVersion="1.0" batchId="PLZ01-1" plazaId="PLZ01" createdUtc="2026-12-01T00:00:00Z">
          <Transactions>
            <Txn id="PLZ01-1-000001" seq="1" lane="1" ts="2026-12-01T00:00:00Z" vehicleClass="2" {amountAttr}="275">
              <Transponder agency="CTA" id="CTA-0000001"/>
            </Txn>
            <Txn id="PLZ01-1-000002" seq="2" lane="1" ts="2026-12-01T00:00:00Z" vehicleClass="2" {amountAttr}="275">
              <Plate state="TX" number="ABC1234" confidence="0.91" imageRef="img-x"/>
            </Txn>
          </Transactions>
          <Trailer count="{declaredCount}" totalAmountCents="{declaredTotal}"/>
        </TollBatch>
        """;

    [Fact]
    public void Valid_file_parses_with_classification_inputs()
    {
        var batch = BatchFileParser.Parse(Encoding.UTF8.GetBytes(Xml()));

        Assert.Equal("PLZ01-1", batch.BatchId);
        Assert.Equal(2, batch.Transactions.Count);
        Assert.Equal("CTA-0000001", batch.Transactions[0].TransponderId);
        Assert.Equal(0.91, batch.Transactions[1].PlateConfidence);
    }

    [Fact]
    public void Trailer_count_mismatch_is_rejected() =>
        Assert.Contains("Trailer count", Assert.Throws<BatchValidationException>(() => BatchFileParser.Parse(Encoding.UTF8.GetBytes(Xml(declaredCount: 3)))).Message);

    [Fact]
    public void Trailer_total_mismatch_is_rejected() =>
        Assert.Contains("Trailer total", Assert.Throws<BatchValidationException>(() => BatchFileParser.Parse(Encoding.UTF8.GetBytes(Xml(declaredTotal: 1)))).Message);

    [Fact]
    public void Schema_violation_is_rejected() =>
        Assert.Contains("Schema validation", Assert.Throws<BatchValidationException>(() => BatchFileParser.Parse(Encoding.UTF8.GetBytes(Xml(amountAttr: "amount")))).Message);

    // The schema only constrains elements in its own namespace. Before the fix, a root in any other namespace was
    // validated laxly (a warning nobody saw), the parser then hit a NullReferenceException, and because that isn't a
    // BatchValidationException the staging activity retried it forever instead of quarantining the file.
    [Theory]
    [InlineData("xmlns=\"urn:cta:toll-batch:v2\"")]
    [InlineData("")]
    public void Root_in_another_namespace_is_rejected_not_skipped(string xmlns)
    {
        var xml = Xml().Replace("xmlns=\"urn:cta:toll-batch:v1\"", xmlns);
        var ex = Assert.Throws<BatchValidationException>(() => BatchFileParser.Parse(Encoding.UTF8.GetBytes(xml)));
        Assert.Contains("root element", ex.Message);
    }

    [Fact]
    public void Truncated_file_is_rejected()
    {
        var bytes = Encoding.UTF8.GetBytes(Xml());
        Assert.Throws<BatchValidationException>(() => BatchFileParser.Parse(bytes[..(bytes.Length / 2)]));
    }

    [Fact]
    public void Dtd_and_external_entities_are_refused() =>
        Assert.Throws<BatchValidationException>(() => BatchFileParser.Parse(Encoding.UTF8.GetBytes(
            Xml(extra: "<!DOCTYPE TollBatch [<!ENTITY xxe SYSTEM \"file:///etc/passwd\">]>"))));

    [Fact]
    public void Checksum_is_lowercase_sha256_hex() =>
        Assert.Equal("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", BatchFileParser.Sha256Hex("abc"u8));
}
