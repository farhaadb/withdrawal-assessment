using Amazon.SimpleNotificationService;
using Microsoft.AspNetCore.Http.Timeouts;
using Npgsql;
using Withdrawals.Api;

var builder = WebApplication.CreateBuilder(args);
var config = builder.Configuration;

// Logging: structured JSON. Scopes carry the W3C trace id, which is the correlation id across services.
builder.Logging.AddJsonConsole(o => o.IncludeScopes = true);

// Database: pooled connections for requests; a separate, non-pooled source for the outbox relay's leader lock.
var connectionString = await Database.ConnectionStringAsync(config);
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(connectionString));
builder.Services.AddKeyedSingleton(PostgresOutbox.ConnectionKey, (_, _) => NpgsqlDataSource.Create(Database.WithoutPooling(connectionString)));
builder.Services.AddSingleton<IWithdrawalStore, PostgresWithdrawalStore>();

// Events: the outbox relay publishes to SNS. AWS credentials come from the default chain (the IAM role), never from config.
builder.Services.Configure<SnsOptions>(config.GetSection("Events:Sns"));
builder.Services.Configure<OutboxOptions>(config.GetSection("Events:Outbox"));
builder.Services.AddSingleton<IAmazonSimpleNotificationService>(_ => new AmazonSimpleNotificationServiceClient());
builder.Services.AddSingleton<IEventPublisher, SnsEventPublisher>();
builder.Services.AddHostedService<OutboxRelay>();

// HTTP: WithdrawalsController (/accounts/{accountId}/withdrawals). Database pressure becomes a fast 503,
// and the server gives up before the load balancer and the client do.
builder.Services.AddControllers();
builder.Services.AddProblemDetails();
builder.Services.AddExceptionHandler<TransientDatabaseErrorHandler>();
builder.Services.AddRequestTimeouts(o =>
    o.DefaultPolicy = new RequestTimeoutPolicy { Timeout = config.GetValue<TimeSpan>("Http:RequestTimeout") });

var app = builder.Build();
app.UseExceptionHandler();
app.UseRequestTimeouts();
app.MapControllers();
app.Run();
