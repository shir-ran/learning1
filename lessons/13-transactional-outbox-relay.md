# Lesson 13 — Publishing the transactional outbox

In Session 12, `POST /orders` committed the order and its `OrderCreated` event
in one PostgreSQL transaction. In this session, build and test a polling relay
locally with PostgreSQL, Kafka, and Spring. Use the existing publisher so the
event still goes to `orders.created.v1` with the order ID as its Kafka key.
Preserve the original event ID when retrying.

## A. Read one pending event

Add a record named `PendingOutboxEvent(UUID eventId, String payload)` and a
method named `Optional<PendingOutboxEvent> findNextPending()` to
`OutboxEventRepository`. Use `JdbcTemplate.query(...)` with a row mapper,
then take the first element as an `Optional`. Map the UUID with
`getObject("event_id", UUID.class)` and the payload with `getString("payload")`.

```sql
SELECT event_id, payload::text AS payload
FROM outbox_event
WHERE published_at IS NULL
  AND event_type = 'OrderCreated'
ORDER BY created_at, event_id
LIMIT 1
```

Test with PostgreSQL. Verify an empty result when there are no pending rows,
skip an older row that is already marked published, and verify the returned
ID and payload match the first pending row. Use controlled timestamps to
make ordering predictable. Isolate the test data in its own database or test
class with rollback so pending rows from other tests cannot change the result.

## B. Publish once on demand

Add a relay service with a manually callable `publishNext()` method. Read one
row, deserialize the stored JSON into `OrderCreated` using the existing
`ObjectMapper`, and pass the recovered event to `OrderEventPublisher.publish`.
Wait for the result with a bounded timeout. After a successful send, update
the row by event ID with `published_at = CURRENT_TIMESTAMP`, guarded by
`published_at IS NULL`. Verify the update affected one row.

Leave the row pending on send failure or timeout. A timeout while waiting for
the future can leave the send outcome unknown, and the send can still finish
later. Treat interruption as a failed attempt and preserve the thread's
interrupt status. Keep this version single-worker until exercise D.

## C. Prove both failure paths

1. Publish successfully and verify the Kafka event and non-null
   `published_at`. A second poll should skip that row.
2. Simulate a failed send. Verify `published_at` remains null. Restore
   publishing, run the relay again, and verify the row is marked.
3. Let the real send succeed, then fail the mark operation once. Run the
   relay again and verify two Kafka records with the same event ID at
   different offsets, but only one consumer-side projection. This models
   the persisted state left by a crash between Kafka and PostgreSQL.

Invoke the relay explicitly in these tests and keep scheduling disabled so
the tests control each attempt.

## D. Coordinate workers and add scheduling

Use one short database transaction per attempt, from selecting one row with
`FOR UPDATE SKIP LOCKED` through the bounded acknowledgement wait and mark.
Keep the lock and update in the same transaction. In the concurrency test,
hold the first worker at the publish step and confirm a second worker skips
its locked row. This lab design holds a database connection and row lock
while waiting on Kafka. It prevents simultaneous claims but still allows a
retry after Kafka succeeds and the database transaction fails.

Once the tests pass, add an opt-in fixed-delay scheduler that calls the
transactional service from another bean. Add a delay between attempts and
log failures with their event IDs. A permanently invalid row can block this
simple oldest-first loop. Discuss how retry scheduling and quarantining
would keep other events moving in production.

## Interview debrief

1. Why is a Kafka acknowledgement required before marking a row published?
2. How can the Kafka record exist when `published_at` is still null?
3. What does row locking prevent, and which failure window remains?
4. Why do we keep the order ID as the Kafka key and use the event ID for
   deduplication?

## References

- [Spring Kafka send results and timeouts](https://docs.spring.io/spring-kafka/reference/kafka/sending-messages.html)
- [PostgreSQL SELECT and row locking](https://www.postgresql.org/docs/current/sql-select.html)

## smoke test the application from the terminal and check the publication:

```powershell
Set-Location 'C:\Users\shirr\Documents\ChatGPT\AWSAndKafka'

docker compose stop order-service
docker compose up -d kafka postgres
docker compose ps

$env:JAVA_HOME = 'C:\Program Files\Eclipse Adoptium\jdk-21.0.13.10002-hotspot'
$env:Path = "$env:JAVA_HOME\bin;$env:Path"

$env:SPRING_PROFILES_ACTIVE = 'database'
$env:SPRING_DATASOURCE_URL = 'jdbc:postgresql://127.0.0.1:55432/orders'
$env:SPRING_DATASOURCE_USERNAME = 'orders'
$env:SPRING_DATASOURCE_PASSWORD = 'orders-local-password'
$env:SPRING_KAFKA_BOOTSTRAP_SERVERS = 'localhost:29092'
$env:OUTBOX_RELAY_ENABLED = 'true'

& 'C:\Program Files\JetBrains\IntelliJ IDEA Community Edition 2023.1.3\plugins\maven\lib\maven3\bin\mvn.cmd' spring-boot:run
```
from the second terminal run the request and check changes in the DB:
```powershell
Set-Location 'C:\Users\shirr\Documents\ChatGPT\AWSAndKafka'

Invoke-RestMethod http://localhost:8080/actuator/health

$body = @{
    customerId  = 'outbox-smoke2'
    totalAmount = 49.90
} | ConvertTo-Json

$response = Invoke-RestMethod `
    -Method Post `
    -Uri 'http://localhost:8080/orders' `
    -ContentType 'application/json' `
    -Body $body

$response
$eventId = $response.eventId

docker compose exec -T postgres psql -U orders -d orders `
    -c "SELECT event_id, published_at FROM outbox_event WHERE event_id = '$eventId';"

docker compose exec -T postgres psql -U orders -d orders `
    -c "SELECT order_id, event_id, customer_id FROM order_projection WHERE event_id = '$eventId';"

```
Pass criteria: the POST returns an eventId, the outbox row has a published_at timestamp, and the projection query returns one row for that event. If the relay is still processing, rerun the two SELECT commands after a few seconds using the same $eventId.

## Completed outcome

- Verified that a failed send leaves the row pending and a successful retry
  marks it published using the original event ID.
- Simulated a failed database update after a successful Kafka send. The retry
  produced two deliveries of the same event and one consumer-side projection.
- Added transactional row selection with `FOR UPDATE SKIP LOCKED` and a
  two-worker integration test that checks only one worker publishes the row.
- Passed the local smoke test with the scheduler enabled. The event ID from
  `POST /orders` matched both the published outbox row and the PostgreSQL
  projection.
