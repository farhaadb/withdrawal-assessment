using System.Diagnostics.CodeAnalysis;

namespace Withdrawals.Api;

public sealed record WithdrawalRequest(long AccountId, Amount Amount, string IdempotencyKey);

public enum WithdrawalOutcome { Completed, InsufficientFunds, AccountNotFound, KeyReusedWithDifferentAmount }

/// <summary>The status column of the withdrawals table. The SQL, the replay rule and the API all use these, so they can't drift.</summary>
public static class WithdrawalStatus
{
    public const string Pending = "PENDING";     // only ever visible inside the withdrawal's own transaction
    public const string Completed = "COMPLETED";
    public const string Rejected = "REJECTED";
}

public sealed record WithdrawalResult(
    WithdrawalOutcome Outcome, Guid? TransactionId = null, DateTime? CreatedAt = null, bool Replayed = false)
{
    /// <summary>The same key was used before: answer with the original outcome, or refuse if the amount differs.</summary>
    public static WithdrawalResult Replay(StoredWithdrawal original, WithdrawalRequest request) =>
        original.Amount != request.Amount.Value
            ? new(WithdrawalOutcome.KeyReusedWithDifferentAmount)
            : new(original.Status == WithdrawalStatus.Completed ? WithdrawalOutcome.Completed : WithdrawalOutcome.InsufficientFunds,
                  original.Id, original.CreatedAt, Replayed: true);
}

/// <summary>A committed row of the withdrawals table (the transaction record).</summary>
public sealed record StoredWithdrawal(Guid Id, decimal Amount, string Status, string? RejectionReason, DateTime CreatedAt);

/// <summary>The one seam between the endpoints and the database, so the endpoints can be unit tested with a fake.</summary>
public interface IWithdrawalStore
{
    Task<WithdrawalResult> WithdrawAsync(WithdrawalRequest request, CancellationToken ct);
    Task<StoredWithdrawal?> FindAsync(long accountId, Guid transactionId, CancellationToken ct);
}

/// <summary>
/// The client's Idempotency-Key header, required on every withdrawal: the same key always gets the same outcome,
/// and never a second debit.
/// </summary>
public static class IdempotencyKey
{
    public const string Header = "Idempotency-Key";
    public const string Rule = "An Idempotency-Key header of 1 to 64 characters is required (a UUID is recommended).";

    public static bool IsValid([NotNullWhen(true)] string? key) => key is { Length: > 0 and <= 64 };
}
