using OutboxRelay.Api.Data;

namespace OutboxRelay.Api.Outbox;

public interface IOutboxSink
{
    Task DeliverAsync(OutboxMessage message, CancellationToken ct);
}

public sealed class PermanentDeliveryException(string message) : Exception(message);