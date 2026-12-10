using System.Text;
using OutboxRelay.Api.Data;

namespace OutboxRelay.Api.Outbox;

public sealed class HttpOutboxSink(
    HttpClient httpClient,
    IConfiguration config,
    ILogger<HttpOutboxSink> logger) : IOutboxSink
{
    public async Task DeliverAsync(OutboxMessage message, CancellationToken ct)
    {
        var targetUrl = config["Ledger:EndpointUrl"];
        if (string.IsNullOrWhiteSpace(targetUrl))
            throw new InvalidOperationException("Ledger:EndpointUrl is not configured.");

        using var request = new HttpRequestMessage(HttpMethod.Post, targetUrl)
        {
            Content = new StringContent(message.PayloadJson, Encoding.UTF8, "application/json")
        };
        request.Headers.Add("X-Outbox-Id", message.Id.ToString());

        using var response = await httpClient.SendAsync(request, ct);
        if (response.IsSuccessStatusCode)
        {
            logger.LogInformation("Booked voucher {Id} to {Url}", message.Id, targetUrl);
            return;
        }

        var status = (int)response.StatusCode;
        var body = await response.Content.ReadAsStringAsync(ct);
        var summary = $"Ledger returned {status}: {body}".Trim();

        if (status is >= 400 and < 500 and not 408 and not 429)
            throw new PermanentDeliveryException(summary);

        throw new HttpRequestException(summary);
    }
}
