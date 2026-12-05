using System.Text.Json;
using Amazon.SecretsManager;
using Amazon.SecretsManager.Model;
using Dapper;
using Npgsql;

namespace Withdrawals.Api;

/// <summary>Connecting to Postgres: the connection string, its credentials, and the one helper every query uses.</summary>
public static class Database
{
    /// <summary>
    /// Host, database, pool sizes and timeouts come from Database:ConnectionString; the credentials come from AWS Secrets
    /// Manager, whose ARN is in Database:SecretArn (each overridable by environment variable, e.g. Database__SecretArn).
    /// The secret is fetched once at startup: if that fails, the instance fails to start and never takes traffic.
    /// Without an ARN (local development), the connection string is used as-is, e.g. from dotnet user-secrets.
    /// </summary>
    public static async Task<string> ConnectionStringAsync(IConfiguration config)
    {
        var connectionString = config["Database:ConnectionString"] ?? "";
        if (config["Database:SecretArn"] is not { Length: > 0 } secretArn)
            return connectionString;

        using var secretsManager = new AmazonSecretsManagerClient(); // default credential chain: the service's IAM role
        var secret = await secretsManager.GetSecretValueAsync(new GetSecretValueRequest { SecretId = secretArn });
        return WithCredentials(connectionString, secret.SecretString);
    }

    /// <summary>Adds the username and password from a Secrets Manager database secret (JSON) to a connection string.</summary>
    public static string WithCredentials(string connectionString, string secretJson)
    {
        var credentials = JsonSerializer.Deserialize<Credentials>(secretJson, JsonSerializerOptions.Web)
            ?? throw new InvalidOperationException("The database secret is empty.");
        return new NpgsqlConnectionStringBuilder(connectionString)
        {
            Username = credentials.Username,
            Password = credentials.Password,
        }.ConnectionString;
    }

    /// <summary>The outbox relay's leader lock must live on its own connection, never on one shared through the pool.</summary>
    public static string WithoutPooling(string connectionString) =>
        new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString;

    /// <summary>A parameterised command: values are always sent as parameters, never spliced into the SQL text.</summary>
    public static CommandDefinition Command(string sql, object args, CancellationToken ct, NpgsqlTransaction? transaction = null) =>
        new(sql, args, transaction, cancellationToken: ct);

    private sealed record Credentials(string Username, string Password);
}
