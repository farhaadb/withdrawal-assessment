namespace Withdrawals.Api;

/// <summary>
/// The only seam that knows about the broker. SNS today; Kafka, Azure Service Bus or Pub/Sub would be another implementation
/// (the per-account ordering key maps to each one's message group / key / session / ordering key).
/// </summary>
public interface IEventPublisher
{
    /// <summary>Publishes the events and reports which ones the broker accepted. Batching is the broker's own concern.</summary>
    Task<PublishResult> PublishAsync(IReadOnlyList<OutboxEvent> events, CancellationToken ct);
}

/// <summary>An event waiting in the outbox table.</summary>
public sealed record OutboxEvent(long Seq, Guid Id, long AccountId, string EventType, string Payload);

public sealed record PublishResult(IReadOnlyList<long> Published, IReadOnlyList<(long Seq, string Error)> Failed);
