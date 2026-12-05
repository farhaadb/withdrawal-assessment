using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Microsoft.Extensions.Options;

namespace Withdrawals.Api;

public sealed class SnsOptions
{
    public string TopicArn { get; set; } = "";
}

/// <summary>
/// Publishes to an SNS FIFO topic: ordered per account, de-duplicated by event id. SNS takes at most 10 messages per call,
/// so events go in batches of 10, all at once (safe: the relay passes at most one event per account).
/// A batch whose call throws counts as failed, so one bad call never loses or blocks the others.
/// </summary>
public sealed class SnsEventPublisher(IAmazonSimpleNotificationService sns, IOptions<SnsOptions> options) : IEventPublisher
{
    public async Task<PublishResult> PublishAsync(IReadOnlyList<OutboxEvent> events, CancellationToken ct)
    {
        var results = await Task.WhenAll(events.Chunk(10).Select(batch => PublishBatchAsync(batch, ct)));
        return new(results.SelectMany(r => r.Published).ToList(), results.SelectMany(r => r.Failed).ToList());
    }

    private async Task<PublishResult> PublishBatchAsync(OutboxEvent[] batch, CancellationToken ct)
    {
        try
        {
            var response = await sns.PublishBatchAsync(new PublishBatchRequest
            {
                TopicArn = options.Value.TopicArn,
                PublishBatchRequestEntries = batch.Select(e => new PublishBatchRequestEntry
                {
                    Id = e.Seq.ToString(),                     // batch-local id, used to match results back to rows
                    Message = e.Payload,
                    MessageGroupId = e.AccountId.ToString(),   // FIFO order per account; accounts flow in parallel
                    MessageDeduplicationId = e.Id.ToString(),  // SNS drops re-sends of the same event within 5 minutes
                    MessageAttributes = new Dictionary<string, MessageAttributeValue>
                    {
                        ["eventType"] = new() { DataType = "String", StringValue = e.EventType }, // lets subscribers filter
                    },
                }).ToList(),
            }, ct);

            // AWS SDK v4 returns null (not empty) collections when there is nothing to report.
            return new(
                (response.Successful ?? []).Select(s => long.Parse(s.Id)).ToList(),
                (response.Failed ?? []).Select(f => (long.Parse(f.Id), $"{f.Code}: {f.Message}")).ToList());
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return new([], batch.Select(e => (e.Seq, ex.Message)).ToList());
        }
    }
}
