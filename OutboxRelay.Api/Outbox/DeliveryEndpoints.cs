using Microsoft.EntityFrameworkCore;
using OutboxRelay.Api.Data;

namespace OutboxRelay.Api.Outbox;

public static class DeliveryEndpoints
{
    private static readonly HashSet<string> AllowedStatuses = ["Pending", "Sent", "Dead"];

    public static void MapDeliveryEndpoints(this IEndpointRouteBuilder app)
    {
        app.MapGet("/deliveries", ListAsync);
        app.MapPost("/deliveries/{id:guid}/retry", RetryAsync);
    }

    private static async Task<IResult> ListAsync(
        string? status,
        AppDbContext db,
        CancellationToken ct)
    {
        var query = db.OutboxMessages.AsNoTracking();

        if (!string.IsNullOrWhiteSpace(status))
        {
            if (!AllowedStatuses.Contains(status))
                return Results.Problem("status must be Pending, Sent, or Dead.", statusCode: 400);

            query = query.Where(x => x.Status == status);
        }

        var items = await query
            .OrderBy(x => x.NextAttemptAt)
            .Take(50)
            .Select(x => new
            {
                x.Id,
                x.EventType,
                x.Status,
                x.Attempts,
                x.NextAttemptAt,
                x.LastError,
                x.PayloadJson
            })
            .ToListAsync(ct);

        return Results.Ok(items);
    }

    private static async Task<IResult> RetryAsync(
        Guid id,
        AppDbContext db,
        CancellationToken ct)
    {
        var now = DateTimeOffset.UtcNow;

        var updated = await db.OutboxMessages
            .Where(x => x.Id == id && x.Status == "Dead")
            .ExecuteUpdateAsync(setters => setters
                .SetProperty(x => x.Status, "Pending")
                .SetProperty(x => x.Attempts, 0)
                .SetProperty(x => x.NextAttemptAt, now)
                .SetProperty(x => x.LastError, (string?)null),
                ct);

        if (updated > 0)
            return Results.Accepted($"/deliveries/{id}", new { id, status = "Pending" });

        var currentStatus = await db.OutboxMessages
            .AsNoTracking()
            .Where(x => x.Id == id)
            .Select(x => x.Status)
            .SingleOrDefaultAsync(ct);

        if (currentStatus is null)
            return Results.Problem("Delivery not found.", statusCode: 404);

        return Results.Problem($"Only Dead deliveries can be retried (current status: {currentStatus}).", statusCode: 409);
    }
}
