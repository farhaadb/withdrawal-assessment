# Bank account withdrawal: improved

This is my response to the **bank account withdrawal code improvement exercise**. The exercise provides a short Java / Spring Boot snippet: a REST endpoint that checks an account's balance, debits it with `JdbcTemplate`, and publishes a "withdrawal" event to AWS SNS. It asks for that code to be improved without changing the business capability.

I rewrote it in **C# / .NET 10, PostgreSQL (Dapper) and AWS SNS FIFO**. It still does the same thing (debit an account if funds allow, otherwise refuse, and publish an event on success), but it is now **safe under concurrency, retries and crashes**.

## 1. What was wrong with the original (most serious first)

| # | Problem | Consequence |
|---|---|---|
| 1 | Balance read, then updated in a separate statement | Two concurrent withdrawals both pass the check: **overdraft** |
| 2 | No idempotency | A client retry after a timeout **debits twice** |
| 3 | SNS publish sits after the `if/else`, but the success branch returns first | **Successful withdrawals never publish their event** |
| 4 | Database write and SNS publish can't be atomic | Even if reachable, a crash between them **loses the event** |
| 5 | No input validation | A negative amount becomes a **deposit**; zero "succeeds"; 10.005 is silently rounded |
| 6 | Unknown account | `queryForObject` throws, so the client gets a **500** |
| 7 | No record of the withdrawal | Nothing to audit, reconcile or dispute |
| 8 | HTTP 200 + free text for every outcome | Clients parse English; monitoring counts failures as successes |
| 9 | Everything in the controller; SNS client built in the constructor; hard-coded region and ARN | Untestable, unconfigurable |

## 2. Approach

**The initial idea** was to keep the original endpoint's contract unchanged (same route, HTTP 200 + text), fix everything behind it, and add a **v2** endpoint with the improved contract, so existing clients could migrate gradually (deprecation headers on v1, usage metrics per version).

**Final decision:** the brief gives carte blanche, so the new contract **replaces** the original outright. **Assumption: upstream and downstream clients are updated** to it. One contract keeps the code small; the v1 + v2 route above is the way to roll this out if clients can't all change at once.

Guiding principles: **correctness lives in the database** (row locks, constraints, unique keys), and **keep anything that holds a lock or a connection short**.

### Domain context

The brief frames this as a banking operation. At an insurance and investments group, a "withdrawal" is more often a **unit-trust redemption** (units sold at a cut-off price, paid days later) or a **two-pot savings withdrawal** (at least R2,000, once per tax year, paid only after a SARS tax directive, which can't be cancelled once issued). These are **lifecycles, not instant debits**: requested → eligibility and tax → approved → paid. The patterns here carry over directly: the **idempotency key** matters even more (a duplicate claim could use up a member's one withdrawal for the year), and the **outbox events** are what drive each step downstream. A production version adds eligibility rules, unit pricing and settlement, tax directives, verification of the payout bank account, and oversight by the FSCA and the Prudential Authority alongside POPIA and FICA.

## 3. Assumptions

- **Volume:** the brief gives none, so the capacity and cost figures assume about **10 million withdrawals a month** (~4 per second on average, a peak of a few hundred per second).
- **Clients** upstream and downstream are updated to the new contract.
- **Currency** is implicit (ZAR); no currency field.
- **No authentication** (out of scope), so the record doesn't capture **who** initiated a withdrawal. With auth, add `initiated_by`, `channel` and `correlation_id`, taken from the verified token.
- **Business limits** (per-transaction or daily limits, minimum balance, overdraft) are product rules not in the brief.

## 4. The API

| | |
|---|---|
| `POST /accounts/{accountId}/withdrawals` | Body `{"amount": 100.50}`, header **`Idempotency-Key` (required)**. `201 Created` + `Location` + `transactionId` on success. |
| `GET /accounts/{accountId}/withdrawals/{transactionId}` | Look a withdrawal up (the `Location` target). The balance is never exposed. |

Errors are **ProblemDetails** (RFC 9457): `type` is the stable code to branch on, `title` a fixed summary, `detail` what happened on this request.

| Status | `type` | When |
|---|---|---|
| 400 | `/problems/idempotency-key-required`, `/problems/invalid-amount` | Missing key; amount ≤ 0, more than 2 decimals, or too large to store |
| 404 | `/problems/account-not-found` | Unknown account |
| 422 | `/problems/insufficient-funds` | Not enough money (includes `transactionId`: the attempt is recorded) |
| 422 | `/problems/idempotency-key-reused` | Same key, different amount |
| 503 + `Retry-After` | `/problems/temporarily-unavailable` | Database busy or failing over; **retry with the same key** |
| 504 | — (empty body) | The whole request took over 10 s (rare); **retry with the same key** |

A retried request with the same key gets the **original response** again, plus `Idempotent-Replayed: true`.

## 5. How a withdrawal works

One short `READ COMMITTED` transaction, with no network calls inside:

1. **Record the attempt** as a `PENDING` row in `withdrawals`, but only if the account exists: `INSERT INTO withdrawals … SELECT … FROM accounts WHERE id = @AccountId`. This step doesn't look at the balance. There are three possible results:
   - **A row is inserted:** the account exists and the key is new, so carry on.
   - **No row is inserted:** the account doesn't exist → **404**.
   - **The unique constraint on `(account_id, idempotency_key)` rejects it:** this account already used this Idempotency-Key, so it's a retry → roll back and **replay** the stored outcome.

   Because this runs *before* the debit, **a retry never reaches the balance** (fixes problem 2 in section 1: a retry debiting twice).
2. **Check and debit in one statement**: `UPDATE accounts SET balance = balance - @Amount WHERE id = @AccountId AND balance >= @Amount RETURNING balance`.
   The row lock makes a concurrent withdrawal wait, then re-check the *new* balance, so there is **no stale read** (fixes problem 1: the overdraft race). No row → insufficient funds; the rejection is stored, so a retry gets the same answer.
3. **Record the outcome and write the event to an `outbox` table**, in one round trip, in the same transaction (fixes problems 3 and 4: the event never sent, or lost in a crash).
4. **Commit.** The debit, the record and the event become permanent together, or not at all.

A background **outbox relay** then publishes events to SNS:

```
request ─► [ insert record → debit → outcome + outbox row ] ─► COMMIT ─► 201
                                         │
                       outbox table ◄────┘
                            │  relay (one leader across all instances)
                            ▼
                       SNS FIFO topic ─► each consumer's SQS queue
```

- **One leader across all instances** via a Postgres **advisory lock** on a dedicated connection. If the leader dies, its connection drops, the lock is released, and another instance takes over.
- **Ordering:** each poll takes the **oldest unsent event per account**; SNS FIFO uses `MessageGroupId = accountId`. A failed event can never be overtaken by a later one for the same account.
- **At-least-once delivery:** a crash after publishing but before deleting re-sends the event. SNS drops repeats within 5 minutes (`MessageDeduplicationId = eventId`); consumers ignore an `eventId` they've already processed.
- Sent rows are **deleted**: no cleanup job, and the table stays tiny.

### The fixed code

The original `withdraw` method did everything in one place. In the fixed version:

| Original | Fixed version |
|---|---|
| The HTTP part of `withdraw` (inputs and responses) | [`WithdrawalsController.Withdraw`](src/Withdrawals.Api/Controllers/WithdrawalsController.cs) |
| The body of `withdraw` (balance check, update, publish) | [`PostgresWithdrawalStore.ExecuteAsync`](src/Withdrawals.Api/Database/PostgresWithdrawalStore.cs) (below), plus the [outbox relay](src/Withdrawals.Api/Events/OutboxRelay.cs) and [`SnsEventPublisher`](src/Withdrawals.Api/Events/SnsEventPublisher.cs) |
| `WithdrawalEvent` | [`WithdrawalCompleted`](src/Withdrawals.Api/Events/WithdrawalCompleted.cs) |

The direct replacement for the original method body (the SQL statements it runs are the ones shown in the steps above):

```csharp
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
```

## 6. Key choices

| Choice | Why | Trade-off |
|---|---|---|
| **Atomic conditional `UPDATE`** (not `SELECT … FOR UPDATE`, optimistic locking or SERIALIZABLE) | Check and debit can't be separated; the lock is taken as late as possible | Relies on READ COMMITTED (stated explicitly in code) |
| **Idempotency key, unique per account, kept permanently** in the `withdrawals` table | Retries are safe forever, and the check *is* the insert we need anyway: free on the normal path | Clients must send a key |
| **Transactional outbox** | The event exists if and only if the money moved; SNS outages never block withdrawals | At-least-once, so consumers deduplicate |
| **A `withdrawals` table recording every attempt** (successful or rejected; 8 columns; never deleted by the app) | One row does four jobs: detects retries (idempotency), gives an audit trail, supports reconciliation (`balance_after`), and lets events be rebuilt | A full ledger and an enterprise audit trail are downstream concerns |
| **Postgres + Dapper** | No licence cost; row locks suit contended accounts; SQL stays visible | `RETURNING` is the one Postgres-only feature (portable fallback: a `SELECT` in the same transaction) |
| **SNS FIFO behind `IEventPublisher`** | Per-account order, built-in dedup, pay per use (a few dollars a month); the broker can be swapped | AWS-specific at the edge only |
| **`Amount` value type** | An amount can only be created through `TryCreate`, which enforces > 0, at most 2 decimals and a storable size; money is never rounded | — |
| **Two layers, two seams** (`IWithdrawalStore`, `IEventPublisher`) | Controller logic, replay rules, event JSON and SNS batching are unit-testable without a database | SQL itself needs an integration test |

The reasoning behind each decision, with its trade-offs, is in [docs/decisions.md](docs/decisions.md).

**Performance and resilience settings** (connection string, `db/schema.sql`):

- **Timeouts, each shorter than the one around it:** a withdrawal waits at most 1 s for a busy account's lock, any query runs at most 5 s, and a whole request at most 10 s, all shorter than the load balancer's and the client's own timeouts. The server therefore always gives up before the client does, so a client never retries while its original request is still running and holding a lock. When the database is busy, the client gets a quick **503 with `Retry-After`** ("try again in a second") instead of waiting, and retrying is safe because of the idempotency key.
- **Pool:** max 20 / min 5 connections per instance: a cap on how many queries hit the database at once, so a traffic spike gets quick 503s instead of overloading it. That's plenty, because only ~4 connections are busy at 500 withdrawals/s (by Little's law). `idle_in_transaction_session_timeout` 5 s frees locks held by stuck processes. TCP keepalives let a dead leader's lock be released in about a minute, not hours.
- **Storage settings that keep the busiest tables fast as they grow:**
    - **`accounts` leaves 10% of each page free** (`fillfactor = 90`). Every withdrawal updates a balance, and the free space lets Postgres write the updated row on the same page without touching any index, so updates stay cheap and the table doesn't bloat.
    - **The outbox is cleaned up about once a minute** (`autovacuum_vacuum_scale_factor = 0`). Each event row is inserted and then deleted once sent; by default Postgres waits until dead rows reach 20% of the table, which after a backlog could be a long wait, so this keeps the table small.
    - **Ids are time-ordered** (UUIDv7), so new rows always land at the end of the index instead of at random places, which keeps inserts cheap.
- Rough estimates (to confirm by load test): a withdrawal takes ~3–10 ms server-side; events reach SNS in ~50–150 ms.

Security is out of scope, but basics are in: parameterised SQL only, a least-privilege database role (no DELETE on the transaction record), database credentials from **AWS Secrets Manager** (fetched once at startup; the instance won't start without them), AWS access via the IAM role.

## 7. Operations: monitoring, capacity and cost

**Built today:** structured logs (one line per withdrawal, with its trace id). ASP.NET Core and Npgsql also publish built-in metrics (request duration, pool usage and wait time) that any OpenTelemetry exporter collects without code changes.

**Not built: these alarms are recommended for production.**

| Watch | Alarm when | Means |
|---|---|---|
| **Outbox lag** (age of the oldest unsent row) | > 60 s | Relay down, SNS outage or a stuck message: one signal for all three |
| Outbox rows with repeated failures | any | A message SNS keeps rejecting is holding up its account |
| DLQ depth (each SNS subscription and consumer queue) | > 0 | Events failed to deliver or process |
| `CHECK (balance >= 0)` violations (500s) | any | A bug, never a customer outcome |
| 5xx rate, p99 latency | above baseline; p99 > ~100 ms | Service health |
| 503s and 504s (pool, lock, statement or request timeouts) | sustained | Database pressure |
| Pool usage / wait time | > 80% busy, or sustained waits | Connections, not threads, are the limit |
| DB wait events `Lock:transactionid` / `Lock:tuple` | rising | Busy accounts: the signal that would justify a stored procedure |

**Capacity and cost estimates** at ~10 million withdrawals a month. These are order-of-magnitude figures that back up the design choices, not measurements; confirm them with a load test and the AWS pricing calculator:

| | Estimate |
|---|---|
| Load | ~4 withdrawals/s average; assumed peak ~200–400/s |
| Postgres (one primary, 2–4 vCPU, SSD) | Handles roughly 1,000–5,000 withdrawals per second in total, 3–20 times our assumed peak. A **single** account can take about 150–300 withdrawals per second, because withdrawals on the same account wait for each other's row lock. At 500 withdrawals per second only about 4 database connections are in use at any moment, so the pool of 20 per instance is plenty. |
| Per withdrawal | 1 transaction, 4 statements, 1 commit; ~3–10 ms; `withdrawals` grows ~2–3 GB a month |
| SNS FIFO limits | 300 msg/s per account, 3,000 msg/s per topic (more in high-throughput mode); the relay manages several hundred to ~1,000 events/s |
| Messaging cost | SNS FIFO ~$3–5 + a few $ per subscriber; SQS FIFO ~$1–10 per consumer; Secrets Manager ~$0.40. **Tens of dollars in total**; the bill is dominated by Postgres and compute. |

## 8. Data governance

- **Residency:** everything that holds customer data stays in the customers' region (for South Africa, AWS `af-south-1` under POPIA): the service, Postgres **and its backups and snapshots**, the SNS topic, **every consumer's queue and DLQ**, and **logs** (they contain account and transaction ids).
- **Disaster recovery:** AWS has one South African region, so DR is **Multi-AZ within Cape Town**; replicating to another region moves data out of the country and needs an explicit legal basis.
- **Minimisation:** no names or ID numbers anywhere, only account and transaction ids; the balance is never returned by the API or put in an error.
- **Retention:** transaction records are kept for at least the regulatory minimum (e.g. FICA record-keeping, typically 5 years), then archived or anonymised, not kept forever.
- **Encryption:** at rest (RDS, SNS and SQS with KMS) and in transit; in production set `SSL Mode=VerifyFull` in the connection string (Npgsql's default only prefers TLS).
- **Consumers inherit the obligations:** subscribing to the topic requires the same region and retention rules.

## 9. Library usage worth knowing

Behaviour our code relies on that isn't obvious from reading it:

| Library / feature | Where | What to know |
|---|---|---|
| **Dapper** `ExecuteScalarAsync<T?>` | Store: insert, debit | Returns the single value the statement hands back: here, the one column named in its `RETURNING` clause (`created_at` from the insert, `balance` from the debit). It returns **`null` when no row comes back**, and that `null` *is* the answer: "account not found" (insert) or "insufficient funds" (debit). |
| **Dapper** record mapping | `StoredWithdrawal`, `OutboxEvent` | Maps columns to a record's **constructor by position and name, ignoring case**. Postgres folds `AS CreatedAt` to `createdat`; the alias is there to drop the underscore. Column order in the SQL must match the constructor. |
| **Dapper** parameters | `Database.Command` | An anonymous object's properties fill `@Name` placeholders; unused properties are ignored, so one `args` object serves several statements. Arrays go to Npgsql natively (`seq = ANY(@Seqs)`). |
| **Npgsql** multi-statement command | Store: outcome + outbox insert | Two `;`-separated statements in one command go to Postgres in **one round trip**. |
| **Npgsql** `NpgsqlDataSource` | `Program.cs` | Owns the connection pool. A second data source with `Pooling=false` gives the relay a **dedicated connection**, because a session-level advisory lock lives exactly as long as its connection. |
| **Npgsql** connection string | `appsettings.json` | `Timeout` = wait for a pooled connection (then 503); `Command Timeout` = client-side statement limit; `Keepalive` = Npgsql's own idle probe; `Options=-c …` sets **server** settings per session (`lock_timeout`, `statement_timeout`, `idle_in_transaction_session_timeout`, TCP keepalives) without touching the database config. |
| **Npgsql** exceptions | Store, 503 handler | `PostgresException.ConstraintName` identifies the duplicate key; `NpgsqlException.IsTransient` covers timeouts, pool exhaustion and dropped connections. A failed statement **aborts the whole transaction**, so the store rolls back before reading the original. |
| **Postgres** `pg_try_advisory_lock` | `PostgresOutbox` | Returns `true`/`false` immediately; the lock is released when the session ends, which is what makes relay failover automatic. |
| **AWS SDK v4** collections | `SnsEventPublisher` | Response lists are **`null`, not empty**, when there's nothing to report, hence `?? []`. |
| **SNS** `PublishBatch` (FIFO) | `SnsEventPublisher` | At most **10 messages per call**; success or failure is reported **per entry**. `MessageGroupId` (ordering) and `MessageDeduplicationId` (5-minute dedup) only exist on FIFO topics. The SDK retries failed calls itself. |
| **AWS SDK** default credentials | SNS and Secrets Manager clients | `new …Client()` with no arguments uses the **default credential chain** (the IAM role); region comes from the environment. No keys in code or config. |
| **ASP.NET Core** `[ApiController]` | `WithdrawalsController` | Binds the JSON body automatically and returns a **400 ProblemDetails for malformed JSON** before the action runs. |
| **ASP.NET Core** `IExceptionHandler` | `TransientDatabaseErrorHandler` | A hook that runs whenever a request throws an exception nobody caught (enabled by `AddExceptionHandler` and `UseExceptionHandler` in `Program.cs`). The handler inspects the exception and returns `true` if it wrote the response itself, or `false` to pass it on. Ours handles only temporary database errors (pool exhausted, lock or statement timeout, dropped connection), answering **503 with `Retry-After`**. It returns `false` for anything else, which falls through to ASP.NET Core's default: a **500** ProblemDetails response. |
| **ASP.NET Core** request timeouts | `Program.cs` | Cancels the request's `CancellationToken` after 10 s; it's cooperative, so it works because every database call receives that token. It then answers **504 with an empty body**; our 503 handler never sees it. |
| **.NET** `Guid.CreateVersion7()` | Store | Time-ordered UUIDs (.NET 9+): new keys land at the end of the primary-key index. |
| **C#** constant interpolation | Store SQL | `$"… '{WithdrawalStatus.Completed}' …"` is resolved **at compile time**, so the status values in SQL can't drift from the code. |

## 10. Known limitations

- **One event per account per relay cycle** keeps ordering guaranteed; a single extremely busy account (sustained ~30–50+ withdrawals/s) would see its events lag. Fix if needed: a per-account sequence number in the event, so consumers enforce order and the relay can batch.
- **During an SNS outage** the relay retries every poll cycle (plus the AWS SDK's own retries); backing off is a future improvement.
- Password rotation is picked up on restart (alternating-users rotation keeps the old password valid meanwhile).
- **The code builds cleanly and the HTTP paths were smoke-tested, but the SQL was not executed against a live Postgres** (the brief doesn't require it to run).

## 11. Future improvements and rejected options

**Next, each with the signal that would justify it:** the alarms in section 7 (outbox lag, DLQ depth, database pressure) · a mandatory dead-letter queue on every SNS subscription · RDS Multi-AZ DB cluster or Aurora (faster commits and failover) · periodic secret refresh or RDS IAM auth · relay backoff during SNS outages · per-account event sequence numbers (busy accounts) · SNS FIFO archive and replay · a stored procedure for the debit, only if load tests show lock contention · partitioning `withdrawals` · Graviton (arm64) instances, up to ~20% cheaper.

**Considered and rejected:**

| Option | Why not |
|---|---|
| Redis (lock, cache or idempotency pre-check) | The database check is free on the normal path; Redis would add ~2 operations per request, can't commit with the debit, and the unique constraint must stay anyway |
| Kafka / RabbitMQ | No gain at this volume; a stuck message blocks a whole partition; still needs the outbox |
| `LISTEN/NOTIFY` to wake the relay instantly | Every withdrawal would wait for the same shared lock when it commits, so all withdrawals would queue behind each other; checking every 200 ms is fast enough |
| `synchronous_commit = off` | Shorter waits, but a crash can lose withdrawals already confirmed |
| Distributed SQL | Adds write capacity we don't need, at the cost of slower commits and retries on busy accounts |

## 12. Repository layout and running it

```
db/schema.sql                 tables, constraints, storage settings, app role
src/Withdrawals.Api/
  Controllers/                WithdrawalsController
  Domain/                     Amount, request/result types, replay rule, IWithdrawalStore
  Database/                   all SQL: PostgresWithdrawalStore, PostgresOutbox, connection setup, 503 handler
  Events/                     event contract, IEventPublisher, SnsEventPublisher, OutboxRelay
  Program.cs, appsettings.json
```

`dotnet build src/Withdrawals.Api` (needs the .NET 10 SDK or later). Configure `Database:ConnectionString` (or `Database:SecretArn`) and `Events:Sns:TopicArn`; apply `db/schema.sql`. No tests are included, per the brief.
