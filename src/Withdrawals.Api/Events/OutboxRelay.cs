using Microsoft.Extensions.Options;
using Npgsql;

namespace Withdrawals.Api;

public sealed class OutboxOptions
{
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromMilliseconds(200);
    public TimeSpan LeaderRetryInterval { get; set; } = TimeSpan.FromSeconds(5);
    public int BatchSize { get; set; } = 100;
}

/// <summary>
/// Publishes committed outbox events. It runs in every instance, but only the leader (see PostgresOutbox) publishes:
/// one active relay, with automatic failover. Delivery is at least once (a crash between publishing and deleting
/// re-sends an event); SNS FIFO de-duplication and consumers absorb that.
/// </summary>
public sealed class OutboxRelay(
    [FromKeyedServices(PostgresOutbox.ConnectionKey)] NpgsqlDataSource db,
    IEventPublisher publisher,
    IOptions<OutboxOptions> options,
    ILogger<OutboxRelay> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var settings = options.Value;
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await using var connection = await db.OpenConnectionAsync(stoppingToken);
                if (await PostgresOutbox.TryBecomeLeaderAsync(connection, stoppingToken))
                {
                    logger.LogInformation("This instance is now the outbox relay leader");
                    while (true)
                        if (await PublishNextBatchAsync(connection, settings.BatchSize, stoppingToken) == 0)
                            await Task.Delay(settings.PollInterval, stoppingToken); // idle: look again shortly; busy: carry straight on
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Outbox relay failed; retrying");
            }

            await Task.Delay(settings.LeaderRetryInterval, stoppingToken);
        }
    }

    private async Task<int> PublishNextBatchAsync(NpgsqlConnection connection, int batchSize, CancellationToken ct)
    {
        var events = await PostgresOutbox.NextBatchAsync(connection, batchSize, ct);
        if (events.Count == 0)
            return 0;

        var result = await publisher.PublishAsync(events, ct);
        await PostgresOutbox.DeleteAsync(connection, result.Published, ct);
        foreach (var (seq, error) in result.Failed)
        {
            logger.LogWarning("Publishing outbox event {Seq} failed: {Error}", seq, error);
            await PostgresOutbox.RecordFailureAsync(connection, seq, error, ct);
        }

        return result.Published.Count;
    }
}
