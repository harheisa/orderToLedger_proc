using System.Text;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using OutboxRelay.Api.Data;

namespace OutboxRelay.Api.Webhooks;

public static class IngestWebhook
{
    public static async Task<IResult> Handle(
        string source,
        HttpRequest request,
        AppDbContext db,
        IConfiguration config,
        CancellationToken ct)
    {
        var idempotencyKey = request.Headers["Idempotency-Key"].ToString().Trim();
        if (string.IsNullOrEmpty(idempotencyKey))
            return Results.Problem("Missing Idempotency-Key header.", statusCode: 400);

        using var ms = new MemoryStream();
        await request.Body.CopyToAsync(ms, ct);
        var rawBody = ms.ToArray();

        var secret = config["Webhook:Secret"] ?? "dev-secret";
        var signature = request.Headers["X-Signature"].ToString();
        if (!SignatureVerifier.IsValid(rawBody, signature, secret))
            return Results.Problem("Invalid signature.", statusCode: 401);

        var payload = Encoding.UTF8.GetString(rawBody);
        if (!OrderToVoucherMapper.TryMap(source, payload, out var voucherJson, out var mapError))
        {
            return Results.Problem(mapError, statusCode: 400);
        }
        var now = DateTimeOffset.UtcNow;
        var eventId = Guid.NewGuid();

        db.WebhookEvents.Add(new WebhookEvent
        {
            Id = eventId,
            Source = source,
            IdempotencyKey = idempotencyKey,
            PayloadJson = payload,   // raw input kept for audit
            ReceivedAt = now
        });

        db.OutboxMessages.Add(new OutboxMessage
        {
            Id = Guid.NewGuid(),
            EventType = "ledger.voucher.create",
            PayloadJson = voucherJson, // translated accounting entry
            Status = "Pending",
            Attempts = 0,
            NextAttemptAt = now
        });

        try
        {
            await db.SaveChangesAsync(ct);
            return Results.Accepted($"/webhooks/{source}/{eventId}", new { id = eventId, duplicate = false });
        }
        catch (DbUpdateException ex) when (ex.InnerException is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation })
        {
            return Results.Accepted(value: new { duplicate = true });
        }
    }
}
