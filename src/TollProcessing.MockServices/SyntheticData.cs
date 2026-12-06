using System.Text;

namespace TollProcessing.MockServices;

public sealed record AccountDto(string AccountId, string HolderName, string Email, string MailingAddress, bool AutopayEnabled, string? PaymentToken, string Status);

public sealed record VehicleOwnerDto(string PlateNumber, string PlateState, string OwnerName, string MailingAddress);

/// <summary>
/// Deterministic fake customer base so every run of the demo behaves the same way:
/// 50,000 local accounts (CTA-0000001..), each with one vehicle plate; ~85% on autopay with a card on file,
/// a few of which are expired / NSF (→ decline → invoice). Plates not on any account go to the DMV.
/// </summary>
public static class SyntheticData
{
    public const int AccountCount = 50_000;
    public static readonly string[] States = ["TX", "TX", "TX", "TX", "OK", "LA", "NM", "AR"];
    public static readonly string[] InteropAgencies = ["NTA", "SRX", "MBT"];

    private static readonly string[] First = ["Alex", "Jordan", "Sam", "Taylor", "Morgan", "Casey", "Riley", "Jamie", "Avery", "Quinn", "Drew", "Reese", "Skyler", "Rowan", "Parker", "Emerson"];
    private static readonly string[] Last = ["Garcia", "Nguyen", "Smith", "Patel", "Johnson", "Okafor", "Martinez", "Kim", "Brown", "Rossi", "Haddad", "Novak", "Silva", "Cohen", "Ito", "Walker"];
    private static readonly string[] Streets = ["Oak", "Cedar", "Elm", "Lakeview", "Mesquite", "Pecan", "Ridge", "Bluebonnet", "Prairie", "Mill"];

    private static readonly Dictionary<string, int> PlateIndex = BuildPlateIndex();

    public static string TransponderFor(int n) => $"CTA-{n:D7}";

    public static (string State, string Plate) PlateFor(int n)
    {
        var r = new Random(n * 7919);
        var sb = new StringBuilder();
        for (var i = 0; i < 3; i++) sb.Append((char)('A' + r.Next(26)));
        for (var i = 0; i < 4; i++) sb.Append((char)('0' + r.Next(10)));
        return (States[r.Next(States.Length)], sb.ToString());
    }

    /// <summary>A plate that is (almost certainly) not on any account: digits first, so it never collides.</summary>
    public static (string State, string Plate) UnregisteredPlate(Random r)
    {
        var sb = new StringBuilder();
        for (var i = 0; i < 3; i++) sb.Append((char)('0' + r.Next(10)));
        for (var i = 0; i < 3; i++) sb.Append((char)('A' + r.Next(26)));
        return (States[r.Next(States.Length)], sb.ToString());
    }

    public static AccountDto? AccountByTransponder(string transponderId)
    {
        if (!transponderId.StartsWith("CTA-", StringComparison.Ordinal) || !int.TryParse(transponderId[4..], out var n) || n < 1 || n > AccountCount)
        {
            return null;
        }

        return Account(n);
    }

    public static AccountDto? AccountByPlate(string state, string plate) =>
        PlateIndex.TryGetValue($"{state}|{plate}", out var n) ? Account(n) : null;

    public static VehicleOwnerDto? DmvOwner(string state, string plate)
    {
        var h = StableHash($"{state}|{plate}");
        if (h % 20 == 0)
        {
            return null; // ~5%: no registration on file (out-of-state, cloned/fake plate, ...)
        }

        return new VehicleOwnerDto(plate, state, $"{First[h % First.Length]} {Last[(h / 7) % Last.Length]}", Address(h));
    }

    public static AccountDto Account(int n)
    {
        var h = StableHash($"acct-{n}");
        var autopay = h % 100 < 85;
        var tokenRoll = (h / 100) % 100;
        string? token = !autopay ? null : tokenRoll switch
        {
            < 5 => $"tok_expired_{n}",
            < 8 => $"tok_nsf_{n}",
            _ => $"tok_visa_{n}",
        };
        var name = $"{First[h % First.Length]} {Last[(h / 13) % Last.Length]}";
        return new AccountDto($"ACCT-{n:D6}", name, $"customer{n}@example.com", Address(h), autopay, token, "Active");
    }

    public static int StableHash(string s)
    {
        unchecked
        {
            var h = (int)2166136261;
            foreach (var c in s)
            {
                h = (h ^ c) * 16777619;
            }

            return h & 0x7fffffff;
        }
    }

    private static string Address(int h) => $"{100 + (h % 9800)} {Streets[(h / 3) % Streets.Length]} St, Springfield";

    private static Dictionary<string, int> BuildPlateIndex()
    {
        var index = new Dictionary<string, int>(AccountCount);
        for (var n = 1; n <= AccountCount; n++)
        {
            var (state, plate) = PlateFor(n);
            index.TryAdd($"{state}|{plate}", n);
        }

        return index;
    }
}
