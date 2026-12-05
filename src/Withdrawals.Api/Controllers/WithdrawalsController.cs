using System.Diagnostics;
using System.Globalization;
using Microsoft.AspNetCore.Mvc;

namespace Withdrawals.Api;

/// <summary>
/// Withdrawals: replaces the original POST /bank/withdraw (clients are assumed to be updated to this contract).
/// A required Idempotency-Key makes every call safe to retry; real HTTP status codes and ProblemDetails errors replace
/// HTTP 200 + text; a transaction id lets clients look the withdrawal up later.
/// </summary>
[ApiController]
[Route("accounts/{accountId:long}/withdrawals")]
public sealed class WithdrawalsController(IWithdrawalStore withdrawals) : ControllerBase
{
    public sealed record WithdrawalBody(decimal Amount);

    /// <summary>What POST returns on success and GET returns for a lookup. The balance is deliberately not exposed.</summary>
    public sealed record WithdrawalView(Guid? TransactionId, decimal Amount, string Status, string? RejectionReason, DateTime? CreatedAt);

    [HttpPost]
    public async Task<IActionResult> Withdraw(
        long accountId, WithdrawalBody body, [FromHeader(Name = IdempotencyKey.Header)] string? idempotencyKey, CancellationToken ct)
    {
        if (!IdempotencyKey.IsValid(idempotencyKey))
            return Fail(400, "idempotency-key-required", "Idempotency-Key required", IdempotencyKey.Rule);
        if (!Amount.TryCreate(body.Amount, out var amount))
            return Fail(400, "invalid-amount", "Invalid amount",
                $"{body.Amount.ToString(CultureInfo.InvariantCulture)} is not a valid amount. {Amount.Rule}");

        var result = await withdrawals.WithdrawAsync(new(accountId, amount, idempotencyKey), ct);
        if (result.Replayed)
            Response.Headers["Idempotent-Replayed"] = "true";

        return result.Outcome switch
        {
            WithdrawalOutcome.Completed => CreatedAtAction(nameof(Get), new { accountId, transactionId = result.TransactionId },
                new WithdrawalView(result.TransactionId, amount.Value, WithdrawalStatus.Completed, null, result.CreatedAt)),
            WithdrawalOutcome.InsufficientFunds => Fail(422, "insufficient-funds", "Insufficient funds",
                $"Account {accountId} has insufficient funds for a withdrawal of {amount}.", result.TransactionId),
            WithdrawalOutcome.AccountNotFound => Fail(404, "account-not-found", "Account not found",
                $"Account {accountId} does not exist."),
            WithdrawalOutcome.KeyReusedWithDifferentAmount => Fail(422, "idempotency-key-reused", "Idempotency-Key reused",
                $"Idempotency-Key '{idempotencyKey}' was already used on account {accountId} for a different amount."),
            _ => throw new UnreachableException(),
        };
    }

    [HttpGet("{transactionId:guid}")]
    public async Task<IActionResult> Get(long accountId, Guid transactionId, CancellationToken ct) =>
        await withdrawals.FindAsync(accountId, transactionId, ct) is { } w
            ? Ok(new WithdrawalView(w.Id, w.Amount, w.Status, w.RejectionReason, w.CreatedAt))
            : Fail(404, "withdrawal-not-found", "Withdrawal not found", $"No withdrawal {transactionId} on account {accountId}.");

    /// <summary>
    /// A ProblemDetails error. `type` is the stable code clients branch on, `title` a fixed summary of that type,
    /// `detail` what happened on this request.
    /// </summary>
    private ObjectResult Fail(int status, string code, string title, string detail, Guid? transactionId = null)
    {
        var problem = ProblemDetailsFactory.CreateProblemDetails(HttpContext, status, title, type: $"/problems/{code}", detail: detail);
        if (transactionId is not null)
            problem.Extensions["transactionId"] = transactionId;
        return new ObjectResult(problem) { StatusCode = status, ContentTypes = { "application/problem+json" } };
    }
}
