using System.Security.Cryptography;
using System.Text;

namespace OutboxRelay.Api.Webhooks;

public static class SignatureVerifier
{
    public static bool IsValid(byte[] rawBody, string? signatureHex, string secret)
    {
        if (string.IsNullOrWhiteSpace(signatureHex))
            return false;

        byte[] provided;
        try
        {
            provided = Convert.FromHexString(signatureHex.Trim());
        }
        catch (FormatException)
        {
            return false;
        }

        var key = Encoding.UTF8.GetBytes(secret);
        var expected = HMACSHA256.HashData(key, rawBody);
        return CryptographicOperations.FixedTimeEquals(expected, provided);
    }

}
