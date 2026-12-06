using System.Text;

namespace TollProcessing.MockServices;

/// <summary>
/// Renders a fake, slightly noisy "camera capture" of a licence plate as SVG for the human reviewer.
/// The image ref encodes the TRUE plate, so the reviewer can see what the OCR got wrong.
/// </summary>
public static class PlateImage
{
    public static string RefFor(string state, string plate) =>
        "img-" + Convert.ToBase64String(Encoding.UTF8.GetBytes($"{state}|{plate}")).TrimEnd('=').Replace('+', '-').Replace('/', '_');

    public static (string State, string Plate)? Decode(string imageRef)
    {
        try
        {
            var b64 = imageRef.Replace("img-", string.Empty).Replace('-', '+').Replace('_', '/');
            b64 = b64.PadRight(b64.Length + ((4 - (b64.Length % 4)) % 4), '=');
            var parts = Encoding.UTF8.GetString(Convert.FromBase64String(b64)).Split('|');
            return parts.Length == 2 ? (parts[0], parts[1]) : null;
        }
        catch (FormatException)
        {
            return null;
        }
    }

    public static string Svg(string state, string plate)
    {
        // Only ever render [A-Z0-9] - the ref is caller-supplied, so never interpolate raw text into SVG.
        state = new string(state.Where(char.IsAsciiLetterUpper).Take(2).ToArray());
        plate = new string(plate.Where(c => char.IsAsciiLetterUpper(c) || char.IsAsciiDigit(c)).Take(8).ToArray());
        var seed = SyntheticData.StableHash(plate);
        var tilt = ((seed % 9) - 4) * 0.8;
        var blur = 0.6 + ((seed % 5) * 0.25);
        return $"""
            <svg xmlns="http://www.w3.org/2000/svg" width="360" height="190" viewBox="0 0 360 190">
              <defs>
                <filter id="cam" x="-10%" y="-10%" width="120%" height="120%">
                  <feGaussianBlur stdDeviation="{blur:0.00}"/>
                </filter>
                <filter id="grain"><feTurbulence type="fractalNoise" baseFrequency="0.9" numOctaves="2" seed="{seed % 97}"/><feColorMatrix type="saturate" values="0"/><feComponentTransfer><feFuncA type="table" tableValues="0 0.35"/></feComponentTransfer></filter>
              </defs>
              <rect width="360" height="190" fill="#3a3f44"/>
              <g transform="rotate({tilt:0.0} 180 95)" filter="url(#cam)">
                <rect x="40" y="35" width="280" height="120" rx="10" fill="#f4f1e8" stroke="#222" stroke-width="4"/>
                <text x="180" y="62" font-family="Arial, Helvetica, sans-serif" font-size="18" text-anchor="middle" fill="#7a1f1f" letter-spacing="3">{state}</text>
                <text x="180" y="128" font-family="'Courier New', monospace" font-weight="bold" font-size="56" text-anchor="middle" fill="#14213d" letter-spacing="4">{plate}</text>
              </g>
              <rect width="360" height="190" filter="url(#grain)"/>
              <text x="8" y="182" font-family="monospace" font-size="10" fill="#cfd4d8">LANE CAM · IR · 1/1000s</text>
            </svg>
            """;
    }
}
