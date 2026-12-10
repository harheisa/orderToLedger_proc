using System.Text.Json;

namespace OutboxRelay.Api.Webhooks;

public sealed record LedgerVoucher(
    string ExternalOrderId,
    string Source,
    long AmountCents,
    string Currency,
    string Description);

public static class OrderToVoucherMapper
{
    public static bool TryMap(string source, string rawJson, out string voucherJson, out string error)
    {
        voucherJson = "";
        error = "";

        JsonDocument doc;
        try
        {
            doc = JsonDocument.Parse(rawJson);
        }
        catch (JsonException)
        {
            error = "Invalid JSON payload.";
            return false;
        }

        using (doc)
        {
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object)
            {
                error = "Payload must be a JSON object.";
                return false;
            }

            if (!TryReadOrderId(root, out var orderId))
            {
                error = "Missing orderId.";
                return false;
            }

            if (!root.TryGetProperty("amountCents", out var amountEl) ||
                !amountEl.TryGetInt64(out var amountCents) ||
                amountCents <= 0)
            {
                error = "amountCents must be a positive integer.";
                return false;
            }

            var currency = root.TryGetProperty("currency", out var currEl) && currEl.ValueKind == JsonValueKind.String
                ? currEl.GetString()!.Trim().ToUpperInvariant()
                : "EUR";

            if (currency.Length != 3)
            {
                error = "currency must be a 3-letter ISO code.";
                return false;
            }

            var voucher = new LedgerVoucher(
                ExternalOrderId: orderId,
                Source: source,
                AmountCents: amountCents,
                Currency: currency,
                Description: $"{source} order {orderId}");

            voucherJson = JsonSerializer.Serialize(voucher);
            return true;
        }
    }

    private static bool TryReadOrderId(JsonElement root, out string orderId)
    {
        orderId = "";
        if (!root.TryGetProperty("orderId", out var el))
            return false;

        orderId = el.ValueKind switch
        {
            JsonValueKind.String => el.GetString()?.Trim() ?? "",
            JsonValueKind.Number => el.GetRawText(),
            _ => ""
        };

        return !string.IsNullOrEmpty(orderId);
    }
}
