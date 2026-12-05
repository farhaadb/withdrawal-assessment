using System.Data;
using Dapper;
using Npgsql;
using static Withdrawals.Api.Database;

namespace Withdrawals.Api;

/// <summary>
/// A withdrawal is one short READ COMMITTED transaction with no network calls inside. The event goes to the outbox
/// table in the same transaction, so it exists if and only if the money moved.
/// Standard SQL throughout, except RETURNING (Postgres), which saves a round trip while the account row is locked.
/// </summary>
public sealed class PostgresWithdrawalStore(NpgsqlDataSource db, ILogger<PostgresWithdrawalStore> logger) : IWithdrawalStore
{
    public async Task<WithdrawalResult> WithdrawAsync(WithdrawalRequest request, CancellationToken ct)
    {
        var result = await ExecuteAsync(request, ct);
        logger.LogInformation("Withdrawal on account {AccountId}: {Outcome} (transaction {TransactionId}, replayed {Replayed})",
            request.AccountId, result.Outcome, result.TransactionId, result.Replayed);
        return result;
    }

    public async Task<StoredWithdrawal?> FindAsync(long accountId, Guid transactionId, CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct);
        return await connection.QuerySingleOrDefaultAsync<StoredWithdrawal>(
            Command(FindByIdSql, new { AccountId = accountId, Id = transactionId }, ct));
    }

    private async Task<WithdrawalResult> ExecuteAsync(WithdrawalRequest request, CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct);
        // Stated, not assumed: under READ COMMITTED a debit waiting on the row lock re-checks the latest balance.
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);
        var id = Guid.CreateVersion7();
        var args = new { Id = id, request.AccountId, request.IdempotencyKey, Amount = request.Amount.Value };

        DateTime? createdAt;
        try
        {
            // 1. Record the attempt, only if the account exists. It runs first, so a reused key fails here, before the balance is touched.
            createdAt = await connection.ExecuteScalarAsync<DateTime?>(Command(InsertPendingSql, args, ct, transaction));
        }
        catch (PostgresException e) when (e.ConstraintName == IdempotencyIndex)
        {
            await transaction.RollbackAsync(ct); // nothing else has happened yet
            var original = await connection.QuerySingleAsync<StoredWithdrawal>(Command(FindByKeySql, args, ct));
            return WithdrawalResult.Replay(original, request);
        }

        if (createdAt is null)
            return new(WithdrawalOutcome.AccountNotFound); // nothing written; disposing the transaction rolls back

        // 2. Check and debit in one statement under the row lock: concurrent withdrawals can't both pass on a stale balance.
        var balanceAfter = await connection.ExecuteScalarAsync<decimal?>(Command(DebitSql, args, ct, transaction));
        if (balanceAfter is null)
        {
            await connection.ExecuteAsync(Command(RejectSql, args, ct, transaction)); // stored, so a retry gets the same answer
            await transaction.CommitAsync(ct);
            return new(WithdrawalOutcome.InsufficientFunds, id, createdAt);
        }

        // 3. Record the outcome and queue the event in one round trip, while the account row is still locked.
        var @event = new WithdrawalCompleted(Guid.CreateVersion7(), id, request.AccountId, request.Amount.ToString(), createdAt.Value);
        await connection.ExecuteAsync(Command(CompleteSql, new
        {
            Id = id, BalanceAfter = balanceAfter, @event.EventId, @event.AccountId, @event.EventType, Payload = @event.ToJson(),
        }, ct, transaction));
        await transaction.CommitAsync(ct);
        return new(WithdrawalOutcome.Completed, id, createdAt);
    }

    private const string IdempotencyIndex = "ux_withdrawals_idempotency";

    // Status values are built in from WithdrawalStatus at compile time, so the SQL and the code can't drift.
    private const string InsertPendingSql = $"""
        INSERT INTO withdrawals (id, account_id, idempotency_key, amount, status)
        SELECT @Id, a.id, @IdempotencyKey, @Amount, '{WithdrawalStatus.Pending}'
        FROM accounts a
        WHERE a.id = @AccountId
        RETURNING created_at
        """;

    private const string DebitSql = """
        UPDATE accounts
        SET balance = balance - @Amount
        WHERE id = @AccountId AND balance >= @Amount
        RETURNING balance
        """;

    private const string RejectSql =
        $"UPDATE withdrawals SET status = '{WithdrawalStatus.Rejected}', rejection_reason = 'INSUFFICIENT_FUNDS' WHERE id = @Id";

    private const string CompleteSql = $"""
        UPDATE withdrawals SET status = '{WithdrawalStatus.Completed}', balance_after = @BalanceAfter WHERE id = @Id;
        INSERT INTO outbox (id, account_id, event_type, payload) VALUES (@EventId, @AccountId, @EventType, @Payload);
        """;

    // Column order matches the StoredWithdrawal constructor.
    private const string SelectStored =
        "SELECT id, amount, status, rejection_reason AS RejectionReason, created_at AS CreatedAt FROM withdrawals";

    private const string FindByKeySql = $"{SelectStored} WHERE account_id = @AccountId AND idempotency_key = @IdempotencyKey";

    private const string FindByIdSql = $"{SelectStored} WHERE account_id = @AccountId AND id = @Id";
}
