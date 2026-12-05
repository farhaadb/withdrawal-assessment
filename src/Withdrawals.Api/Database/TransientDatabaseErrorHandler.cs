using Microsoft.AspNetCore.Diagnostics;
using Npgsql;

namespace Withdrawals.Api;

/// <summary>
/// When the database is busy or briefly unavailable (pool exhausted, lock_timeout, statement_timeout, failover),
/// fail fast with 503 + Retry-After instead of queueing. Every withdrawal carries an Idempotency-Key, so retrying
/// is safe even if a commit succeeded but its confirmation was lost. Anything else falls through to the default 500.
/// </summary>
public sealed class TransientDatabaseErrorHandler(ILogger<TransientDatabaseErrorHandler> logger) : IExceptionHandler
{
    public async ValueTask<bool> TryHandleAsync(HttpContext http, Exception exception, CancellationToken ct)
    {
        if (!IsTransient(exception))
            return false;

        logger.LogWarning(exception, "Database busy or unavailable; answering 503");
        http.Response.Headers.RetryAfter = "1";
        await Results.Problem(
            statusCode: StatusCodes.Status503ServiceUnavailable,
            type: "/problems/temporarily-unavailable",
            title: "Temporarily unavailable",
            detail: "The database is busy or briefly unavailable. Retry shortly; a withdrawal retried with the same Idempotency-Key is never applied twice.").ExecuteAsync(http);
        return true;
    }

    public static bool IsTransient(Exception exception) => exception
        is NpgsqlException { IsTransient: true }
        or PostgresException { SqlState: PostgresErrorCodes.LockNotAvailable or PostgresErrorCodes.QueryCanceled };
}
