using System.Text.Json;

namespace Withdrawals.Api;

/// <summary>
/// Published when money has left an account. Keeps the original snippet's fields and types (accountId, amount as a string,
/// status), so anything built against that contract still works; a string amount also means no consumer can lose precision
/// by parsing it as a floating-point number. Everything else is additive. Consumers deduplicate on eventId.
/// </summary>
public sealed record WithdrawalCompleted(Guid EventId, Guid TransactionId, long AccountId, string Amount, DateTime OccurredAt)
{
    public string EventType => "WithdrawalCompleted";
    public int SchemaVersion => 1;
    public string Status => "SUCCESSFUL";

    public string ToJson() => JsonSerializer.Serialize(this, JsonSerializerOptions.Web);
}
