using Microsoft.EntityFrameworkCore;
using OutboxRelay.Api.Data;

namespace OutboxRelay.Api.Outbox;

public sealed class OutboxDispatcher(
    IServiceScopeFactory scopeFactory,
    ILogger<OutboxDispatcher> logger) : BackgroundService
{
    private const int MaxAttempts = 5;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));

        while (await timer.WaitForNextTickAsync(stoppingToken))
        {
            try
            {
                while (await ProcessOneAsync(stoppingToken)) { }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Outbox dispatch tick failed.");
            }
        }
    }

    public async Task<bool> ProcessOneAsync(CancellationToken ct)
    {
        using var scope = scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
        var sink = scope.ServiceProvider.GetRequiredService<IOutboxSink>();

        await using var tx = await db.Database.BeginTransactionAsync(ct);

        var message = await db.OutboxMessages
            .FromSqlRaw("""
                SELECT * FROM outbox_messages
                WHERE "Status" = 'Pending' AND "NextAttemptAt" <= NOW()
                ORDER BY "NextAttemptAt"
                FOR UPDATE SKIP LOCKED
                LIMIT 1
                """)
            .FirstOrDefaultAsync(ct);

        if (message is null)
        {
            await tx.CommitAsync(ct);
            return false;
        }

        try
        {
            await sink.DeliverAsync(message, ct);
            message.Status = "Sent";
            message.LastError = null;
        }
        catch (PermanentDeliveryException ex)
        {
            message.Attempts += 1;
            message.Status = "Dead";
            message.LastError = ex.Message;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            message.Attempts += 1;
            message.LastError = ex.Message;

            if (message.Attempts >= MaxAttempts)
            {
                message.Status = "Dead";
            }
            else
            {
                var delaySeconds = Math.Pow(2, message.Attempts);
                message.NextAttemptAt = DateTimeOffset.UtcNow.AddSeconds(delaySeconds);
            }
        }

        await db.SaveChangesAsync(ct);
        await tx.CommitAsync(ct);
        return true;
    }
}
