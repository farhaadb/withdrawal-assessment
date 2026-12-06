# Decision record

The key decisions behind the withdrawal service: what I decided, why, and what it costs. The README has the detail.

---

## 1. One contract replaces the original endpoint
**Decision:** I kept a single endpoint, but replaced the path with one more aligned to REST (`POST /accounts/{accountId}/withdrawals`), assuming clients upstream and downstream will support it. The brief gives carte blanche for this.

**Why:** The accountId is in the path, with accurate status codes and standardised (ProblemDetails) errors, so clients and monitoring can rely on the status instead of parsing text. Having one contract also meant the Idempotency-Key could be required on every request, so every retry is safe.

**Trade-off:** It's a potential breaking change upstream and downstream. If clients can't all change, I'd keep the existing endpoint's contract (with all the fixes behind it), add a v2 endpoint aligned to REST, and migrate clients using deprecation headers.

## 2. Check and debit in one statement
**Decision:** I combined the balance check and the debit into a single database update, so the money is only taken if there's enough in the account.

**Why:** In the original, the balance was read first and updated afterwards, so two withdrawals at the same time could both see enough money and both go through, overdrawing the account. With the check inside the update, the database handles one withdrawal at a time on each account: the second one waits, sees the new balance, and is refused if the money has run out. As a safety net, the database also refuses to let any balance go below zero.

**Trade-off:** Withdrawals on the same account are handled one after another, which is the point, and it only matters for an extremely busy account. It's also simpler than the alternatives, such as locking the account while reading it, or retrying whenever two withdrawals clash.

## 3. A required idempotency key, stored with the withdrawal
**Decision:** I made an `Idempotency-Key` header required on every withdrawal, enforced by a unique constraint on `(account_id, idempotency_key)` in the `withdrawals` table, and I insert the record first, before the balance is touched.

**Why:** In the original, a client that timed out and retried was debited twice. Now a retry with the same key fails on the unique constraint before any money moves, and gets the original outcome back (marked `Idempotent-Replayed: true`). Rejections are stored too, so a retry gets the same answer, while temporary failures roll back so the retry is a fresh, safe attempt. If two identical requests arrive at once, the database makes the second wait and then replay. The check costs nothing extra, because it's the same insert that records the withdrawal.

**Trade-off:** Clients must generate a new unique key for every withdrawal and reuse it only when retrying that withdrawal. Because keys are never forgotten (so even a very late retry is safe), the index that checks them keeps growing with every withdrawal, though it only costs a little storage.

## 4. A `withdrawals` table that records every attempt
**Decision:** I record every withdrawal attempt, successful or rejected, as one row in a `withdrawals` table, written in the same transaction as the debit and never deleted by the application.

**Why:** The original moved money without leaving any trace. This record is what makes retries safe (the idempotency check), gives an audit trail of every attempt including rejections, allows reconciliation through the balance after each withdrawal, and lets events be rebuilt after their outbox rows are deleted. Because it's written in the same transaction as the debit, the record and the balance can never disagree, which is also why it can't live in Redis or a downstream service.

**Trade-off:** It's a record of withdrawals, not a full double-entry ledger, and it doesn't capture who initiated a withdrawal (that needs authentication, which is out of scope). I'd put an immutable enterprise audit trail downstream, fed by the events, and keep rows for the regulatory retention period before archiving them.

## 5. Transactional outbox for the event
**Decision:** I write the withdrawal event as a row in an `outbox` table, in the same transaction as the debit, and a background relay publishes it to SNS afterwards.

**Why:** In the original, the SNS publish was unreachable, and even if it had run, a crash between the database update and the publish would have lost the event. With the outbox, the event exists if and only if the money moved. It also takes SNS out of the request path, so withdrawals are faster and an SNS outage never blocks them: events simply queue until SNS is back. Sent rows are deleted, so the table stays small without a cleanup job.

**Trade-off:** Delivery is at least once: a crash after publishing but before deleting re-sends the event, so consumers must ignore an `eventId` they've already processed (SNS FIFO also drops repeats within 5 minutes). Events arrive slightly after the response (about 50–150 ms), and the relay is one more thing to monitor. I'd alert on outbox lag. I chose this over publishing straight after commit (the event can still be lost) and change data capture (new infrastructure).

## 6. One relay leader via a Postgres advisory lock
**Decision:** I run the outbox relay as a background task inside every instance of the service, and use a Postgres advisory lock so that only one instance publishes at a time.

**Why:** The service runs as several instances behind a load balancer. If every instance published, events would go out several times and could arrive out of order. The lock belongs to a dedicated, non-pooled connection, so if the leader's instance dies, its connection drops, Postgres releases the lock and another instance takes over within seconds. All the relay's queries run on that connection, so a former leader can't keep deleting rows, and TCP keepalives mean even a silently dead leader is noticed in about a minute rather than hours. It needs no infrastructure beyond the database we already have.

**Trade-off:** Only one instance publishes at a time, which leaves ample headroom here (several hundred to about 1,000 events per second), and the relay shares a process with the API. I considered a separate relay service, but rolling deploys briefly run two copies, so it would still need the lock: a second deployable for the same guarantee. I'd split it out only for independent scaling or shared ownership at much higher volume. I rejected leader election through Redis or ZooKeeper as new infrastructure.

## 7. Per-account ordering: SNS FIFO, one event per account per batch
**Decision:** I keep each account's events in order end to end: the relay sends only the oldest unsent event per account in each batch, and publishes to an SNS FIFO topic with the account id as the message group.

**Why:** Systems that use these events, such as statements, need each account's withdrawals in the right order; seeing the second withdrawal before the first would be wrong. SNS FIFO keeps each account's events in order while different accounts flow side by side. To be safe, the relay never sends an account's next event until its previous one has gone through, so one failing event only holds up its own account.

**Trade-off:** A single extremely busy account drains roughly one event per relay cycle (about 30–50 per second), so its events could lag behind. If that ever mattered, I'd add a per-account sequence number to the event so consumers enforce the order themselves and the relay can batch an account's events.

## 8. SNS behind `IEventPublisher` (not Kafka)
**Decision:** I kept SNS, as a FIFO topic, behind an `IEventPublisher` interface so the broker can easily be swapped out (or replaced by a fake in unit tests): only `SnsEventPublisher` knows about SNS.

**Why:** The original already used SNS, so the organisation is on AWS. It's fully managed and costs a few dollars a month at 10 million events, and FIFO isn't slow: 300 messages per second per account and 3,000 per topic, far above our load. Each consumer subscribes its own SQS queue, and I'd require a dead-letter queue on every subscription. Compared with Kafka, a stuck message in SNS FIFO blocks only one account rather than a whole partition, and Kafka wouldn't remove the need for the outbox.

**Trade-off:** It's AWS-specific, but only in `SnsEventPublisher`: switching to Kafka, Azure Service Bus or Pub/Sub means one new class, with the account id becoming the Kafka key, session or ordering key. It lacks Kafka's high-volume replay (SNS FIFO archive and replay is a future option). I'd move to Kafka for sustained tens of thousands of events per second, stream processing, or if the organisation already runs it.

## 9. Postgres + Dapper, portable SQL
**Decision:** I chose PostgreSQL with Dapper, writing standard SQL throughout except for one deliberate Postgres feature, `RETURNING`.

**Why:** Postgres is free, runs as a managed service on AWS, and handles busy accounts well: a second withdrawal on the same account waits its turn instead of failing. Dapper lets me write plain SQL, so the rule that prevents overdrawing (`WHERE balance >= @Amount`) is visible in the code, without a full ORM for a handful of statements. `RETURNING` hands back the new balance in the same statement; on another database it becomes a separate `SELECT`, so switching databases later is cheap.

**Trade-off:** The SQL and mapping are written by hand, with no migration tooling. All writes go through one database server, which caps write throughput (roughly 1,000–5,000 per second, far above our load), and each connection is a process, which is why the pools are kept small. I considered distributed SQL, but it adds write capacity we don't need, at the cost of slower commits and retries on busy accounts. An organisational standard such as SQL Server could override the choice.

## 10. Validation in an `Amount` type
**Decision:** I put the amount rules in an `Amount` type with a private constructor, so the only way to create one is `TryCreate`: the amount must be greater than zero, have at most two decimal places, and be small enough to store.

**Why:** In the original, a negative amount became a deposit, zero "succeeded" while moving nothing, and 10.005 was silently rounded by the database, so the record and the balance could disagree. Because the store only accepts an `Amount`, no caller can skip the rules, including any added later such as a queue consumer or batch job. Amounts with too many decimals are rejected, never rounded, and an amount too large to store gets a clear 400 instead of overflowing into a 500. The type is also easy to unit test on its own.

**Trade-off:** Business limits such as per-transaction or daily withdrawal limits and minimum balances are product rules outside the brief, so I documented them rather than building them. The currency is implicit (ZAR).

## 11. Fail fast under pressure
**Decision:** I set timeouts that are each shorter than the one around it: a withdrawal waits at most 1 s for a busy account's lock, any query runs at most 5 s, and a whole request at most 10 s, all shorter than the load balancer's and the client's own timeouts. I also capped each instance at 20 database connections: a cap on how many queries hit the database at once, so a traffic spike gets quick 503s instead of overloading it. That's plenty, because only about 4 connections are busy at 500 withdrawals per second.

**Why:** In the original, any database problem was a 500, so clients couldn't tell "busy, try again" from "broken". With these timeouts the server always gives up before the client does, so a client never retries while its original request is still running and holding a lock. When the database is busy, the client gets a quick `503` with `Retry-After` ("try again in a second") instead of waiting, and retrying is safe because of the idempotency key.

**Trade-off:** Under extreme load some requests are turned away rather than served slowly. The timeout values are judgement calls, to be tuned with a load test.

## 12. Storage tuning
**Decision:** I added a few one-line storage settings so the busiest tables stay fast as they grow: free space on each page of `accounts`, frequent cleanup of the `outbox`, time-ordered IDs, and a relay that only looks at the oldest outbox rows.

**Why:** Every withdrawal updates a balance, so leaving 10% of each `accounts` page free lets Postgres write the updated row on the same page without touching any index. Outbox rows are inserted and then deleted, so having them cleaned up about once a minute, instead of waiting until a fifth of the table is dead, keeps the table small, even after a backlog. Time-ordered (UUIDv7) IDs always land at the end of the index instead of at random places, which keeps inserts cheap. Looking only at the oldest 1,000 outbox rows keeps each poll quick however large a backlog grows.

**Trade-off:** `accounts` takes about 10% more space, and these settings are specific to Postgres. If one account dominates the oldest outbox rows, other accounts' events wait until it drains.

## 13. Simple structure, two seams
**Decision:** I kept the structure to two short chains, controller → store → Postgres for requests and relay → publisher → SNS for events, with only two interfaces (`IWithdrawalStore` and `IEventPublisher`).

**Why:** The original put HTTP, SQL, business logic and the SNS client all in one controller, so none of it could be tested or reconfigured. The assessment asks for judgment about the right level of complexity, so I only added an interface where the code talks to something external, which is exactly where a fake is useful in tests. Rules that stand on their own live in domain types (`Amount`, the replay rule) and in database constraints. The controller, replay rule, event JSON and SNS batching can all be unit tested without a database.

**Trade-off:** The SQL itself still needs an integration test against a real Postgres.

## 14. Credentials and least privilege
**Decision:** Security is out of scope, so I kept to the basics: the database password comes from AWS Secrets Manager, AWS access uses the service's IAM role, all SQL is parameterised, and the application's database role can't change the schema or delete transaction records.

**Why:** No secrets are in the code or the repo; the config only holds the secret's ARN. The password is fetched once at startup, and if that fails the instance doesn't start, so a misconfigured instance never takes traffic. Sending values as parameters, never pasted into the SQL, rules out SQL injection, and the limited database role means even a bug can't remove the transaction record.

**Trade-off:** A rotated password is only picked up on restart (alternating-user rotation keeps the old one working meanwhile); refreshing it periodically, or IAM database authentication with no password at all, is a future improvement. In production the connection should also require verified TLS (`SSL Mode=VerifyFull`).

## 15. Data governance
**Decision:** I keep everything that holds customer data in the customers' region (for South Africa, AWS `af-south-1` under POPIA), expose only account and transaction ids, and keep transaction records for the regulatory retention period.

**Why:** Residency covers more than the service and the database: backups, the SNS topic, every consumer's queue and dead-letter queue, and the logs all contain customer data. AWS has only one South African region, so disaster recovery is Multi-AZ within Cape Town; replicating to another region would move data out of the country and needs an explicit legal basis. The API never returns the balance, and nothing stores names or ID numbers. Records are kept for at least the regulatory minimum (for example FICA record-keeping, typically five years), then archived or anonymised, and data is encrypted at rest and in transit.

**Trade-off:** Keeping disaster recovery in-region limits the options, and every consumer of the events takes on the same residency and retention obligations. The retention and archiving process is documented but not built.

## 16. Deliberately left out
**Decision:** I considered several common options and deliberately left them out: Redis, `LISTEN/NOTIFY`, `synchronous_commit = off`, stored procedures, and tests.

**Why:**
- **Redis** (as a lock, cache or duplicate pre-check): the database's duplicate check is free on the normal path, because it's the insert we need anyway. Redis and Postgres can't be updated in a single transaction, so a crash between them could leave them disagreeing; the database's unique constraint would have to stay as the real protection, so Redis would only add cost (about two extra operations on every request).
- **`LISTEN/NOTIFY`** (a Postgres feature that could wake the relay the moment an event is saved): every withdrawal would have to wait for the same shared lock when it commits, so withdrawals on different accounts would queue behind each other. Checking for new events every 200 ms is fast enough.
- **`synchronous_commit = off`:** Postgres confirms a withdrawal before it's safely on disk, so the client waits less, but a crash in that brief gap could lose withdrawals the customer was already told had succeeded.
- **Stored procedures:** they'd save a few milliseconds, but split the rules across two languages and tie the code to Postgres. I'd only use one if load tests showed lock contention on busy accounts.
- **Tests:** the brief allows leaving them out; the code is structured so they're easy to add.
