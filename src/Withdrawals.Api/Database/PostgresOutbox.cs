using Dapper;
using Npgsql;
using static Withdrawals.Api.Database;

namespace Withdrawals.Api;

/// <summary>
/// The outbox relay's SQL. Every call takes the relay's dedicated connection: the leader lock lives exactly as long as
/// that connection, and running every query on it means a former leader whose connection broke can't keep deleting rows.
/// </summary>
public static class PostgresOutbox
{
    public const string ConnectionKey = "outbox-relay"; // a non-pooled data source, registered under this key
    private const long LeaderLockId = 4_810_221;        // arbitrary but fixed; must not clash with other apps on this database

    /// <summary>
    /// A session-level advisory lock: only one instance holds it. If that instance dies, its connection drops,
    /// Postgres releases the lock, and another instance takes over.
    /// </summary>
    public static Task<bool> TryBecomeLeaderAsync(NpgsqlConnection connection, CancellationToken ct) =>
        connection.ExecuteScalarAsync<bool>(Command("SELECT pg_try_advisory_lock(@LeaderLockId)", new { LeaderLockId }, ct));

    public static async Task<IReadOnlyList<OutboxEvent>> NextBatchAsync(NpgsqlConnection connection, int batchSize, CancellationToken ct) =>
        (await connection.QueryAsync<OutboxEvent>(Command(NextBatchSql, new { BatchSize = batchSize, Window = batchSize * 10 }, ct))).AsList();

    /// <summary>Published rows are deleted: no cleanup job, and the table stays small. Each event can be rebuilt from withdrawals.</summary>
    public static Task DeleteAsync(NpgsqlConnection connection, IReadOnlyList<long> seqs, CancellationToken ct) =>
        seqs.Count == 0
            ? Task.CompletedTask
            : connection.ExecuteAsync(Command("DELETE FROM outbox WHERE seq = ANY(@Seqs)", new { Seqs = seqs.ToArray() }, ct));

    /// <summary>A failed row stays and is retried next cycle; a message that keeps failing holds up only its own account.</summary>
    public static Task RecordFailureAsync(NpgsqlConnection connection, long seq, string error, CancellationToken ct) =>
        connection.ExecuteAsync(Command(
            "UPDATE outbox SET attempts = attempts + 1, last_error = @Error WHERE seq = @Seq", new { Seq = seq, Error = error }, ct));

    // The oldest unsent event of each account. One event per account per batch means a failed publish can never be
    // overtaken by a later event for the same account. Only the oldest rows (10× the batch) are ranked, so a backlog
    // after an outage doesn't slow every poll; still correct, because an account's earlier event has a smaller seq.
    // Column order matches the OutboxEvent constructor.
    private const string NextBatchSql = """
        SELECT seq, id, account_id AS AccountId, event_type AS EventType, payload
        FROM (SELECT o.*, ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY seq) AS position_in_account
              FROM (SELECT * FROM outbox ORDER BY seq LIMIT @Window) o) ranked
        WHERE position_in_account = 1
        ORDER BY seq
        LIMIT @BatchSize
        """;
}
