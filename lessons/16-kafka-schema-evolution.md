# Lesson 16 — Kafka schema evolution

Evolve the `OrderCreated` JSON contract without requiring producers and
consumers to deploy together. This lab starts with plain JUnit tests and
the JSON mapper used by Spring Kafka's default deserializer.

## Exercise A — Test the two compatibility directions

Use the current `OrderCreated` record as the V1 reader. Define a test-only
`OrderCreatedV2` record with the same fields and an extra `String currency`.
Keep V1 and V2 payload fixtures. V1 contains no currency. V2 adds
`"currency": "USD"` and preserves the original fields, types, and values.

Example V1 payload:

```json
{
  "eventId": "e9a4a325-f165-4b24-bcde-0be1aeb4c323",
  "orderId": "62632bfa-7821-47ab-ad5f-58c188870093",
  "customerId": "schema-test-customer",
  "totalAmount": 49.90,
  "occurredAt": "2026-01-01T10:00:00Z"
}
```

Use `org.springframework.kafka.support.JacksonUtils.enhancedObjectMapper()`
in `OrderCreatedCompatibilityTest`. Read each fixture with the corresponding
target class. For each direction, assert that the shared IDs and amount survive.

- **Backward compatibility:** the V2 reader reads the V1 payload. Assert
  that the absent currency is represented as null by the test record.
- **Forward compatibility:** the V1 reader reads the V2 payload. Assert
  that it still reads the fields it understands.

These tests check payload compatibility directly. A Kafka integration test
can also cover deserializer configuration and type headers.

## Exercise B — Find a breaking change

Try replacing `totalAmount` with `amount`. Assert that the old reader can
still parse the JSON with its permissive mapper but loses `totalAmount`.
Decide whether the change preserves business behavior. Then try a V2 reader
that requires a non-null currency and confirm what happens to the V1 fixture.
Choose how to represent unknown currency before changing the production code.

## Exercise C — Set up Schema Registry from the terminal

A **subject** is the name under which Schema Registry groups versions of a
schema. A subject's version tracks its history. The schema ID identifies the
schema in the registry. For this lab, `FULL` requires the candidate and the
baseline to be readable in both directions.

We use a separate Avro subject to exercise the registry's compatibility
rules. The running order service still uses Spring Kafka's plain JSON
serializer and deserializer on `orders.created.v1`. The registry checks the
Avro schema candidates, and the smoke tests below exercise the JSON payloads
the application actually sends and receives.

### Start Kafka and the registry

Run these commands in PowerShell from the repository root with Docker Desktop
running. The [Compose overlay](../compose.schema-registry.yaml) adds
`confluentinc/cp-schema-registry:8.1.0`. It connects to Kafka at `kafka:9092`
inside Docker and exposes the registry API only at `127.0.0.1:8085` on the
host. The registry's schema storage topic uses a replication factor of one
for this single-broker lab.

```powershell
docker compose -f compose.yaml -f compose.schema-registry.yaml up -d kafka schema-registry
docker compose -f compose.yaml -f compose.schema-registry.yaml ps
curl.exe --fail --silent --show-error http://127.0.0.1:8085/subjects
```

A fresh registry returns `[]` once its HTTP listener is ready. If the first
request closes unexpectedly, wait for `Server started, listening for requests`
in the logs and retry:

```powershell
docker compose -f compose.yaml -f compose.schema-registry.yaml logs --tail 40 schema-registry
```

### Register the V1 baseline and set FULL compatibility

Run the following in the same PowerShell session. The Avro V1 schema has
the original five fields. It uses a fixed-scale decimal for the order amount.

```powershell
$registry = 'http://127.0.0.1:8085'
$subject = 'orders-created-schema-lab-value'
$contentType = 'application/vnd.schemaregistry.v1+json'

$v1 = @'
{
  "type": "record",
  "name": "OrderCreated",
  "namespace": "lab.orders",
  "fields": [
    {"name": "eventId", "type": "string"},
    {"name": "orderId", "type": "string"},
    {"name": "customerId", "type": "string"},
    {"name": "totalAmount", "type": {
      "type": "bytes", "logicalType": "decimal", "precision": 19, "scale": 2
    }},
    {"name": "occurredAt", "type": {
      "type": "long", "logicalType": "timestamp-millis"
    }}
  ]
}
'@

$v1Body = @{ schemaType = 'AVRO'; schema = $v1 } | ConvertTo-Json -Compress
Invoke-RestMethod -Method Post -Uri "$registry/subjects/$subject/versions" `
    -ContentType $contentType -Body $v1Body

Invoke-RestMethod -Method Put -Uri "$registry/config/$subject" `
    -ContentType $contentType -Body '{"compatibility":"FULL"}'

Invoke-RestMethod "$registry/subjects/$subject/versions/1" |
    Select-Object subject, version, id
```

### Check both candidates, then register the compatible one

The compatibility endpoint checks each candidate against version 1 without
creating a version. Use the same Avro record name and keep the five original
fields so the check isolates the effect of adding `currency`.

```powershell
$optionalCurrency = $v1 | ConvertFrom-Json
$optionalCurrency.fields += [pscustomobject]@{
    name = 'currency'
    type = @('null', 'string')
    default = $null
}

$requiredCurrency = $v1 | ConvertFrom-Json
$requiredCurrency.fields += [pscustomobject]@{
    name = 'currency'
    type = 'string'
}

$optionalBody = @{
    schemaType = 'AVRO'
    schema = ($optionalCurrency | ConvertTo-Json -Depth 20 -Compress)
} | ConvertTo-Json -Compress
$requiredBody = @{
    schemaType = 'AVRO'
    schema = ($requiredCurrency | ConvertTo-Json -Depth 20 -Compress)
} | ConvertTo-Json -Compress

$checkUrl = "$registry/compatibility/subjects/$subject/versions/1?verbose=true"
$optionalResult = Invoke-RestMethod -Method Post -Uri $checkUrl `
    -ContentType $contentType -Body $optionalBody
$requiredResult = Invoke-RestMethod -Method Post -Uri $checkUrl `
    -ContentType $contentType -Body $requiredBody

$optionalResult.is_compatible
$requiredResult.is_compatible
$requiredResult.messages

if (-not $optionalResult.is_compatible -or $requiredResult.is_compatible) {
    throw 'Unexpected compatibility result'
}

Invoke-RestMethod -Method Post -Uri "$registry/subjects/$subject/versions" `
    -ContentType $contentType -Body $optionalBody

Invoke-RestMethod "$registry/subjects/$subject/versions/latest" |
    Select-Object subject, version, id
```

We observed `True` for optional currency and `False` for required currency
with `READER_FIELD_MISSING_DEFAULT_VALUE`. With the null default, the new
reader has a value for old events and the old reader can ignore the new
field. With a required field and no default, the new reader cannot construct
a record from V1. We registered the compatible candidate as version `2`.

## Exercise D — Smoke-test both JSON versions

### Start PostgreSQL and Spring

With Kafka and the registry already running, package the current code and
rebuild the Docker app image. The Dockerfile copies the JAR from `target/`,
so rebuilding only the image would reuse whatever JAR was already there.

```powershell
$env:JAVA_HOME = 'C:\Program Files\Eclipse Adoptium\jdk-21.0.13.10002-hotspot'
& 'C:\Program Files\JetBrains\IntelliJ IDEA Community Edition 2023.1.3\plugins\maven\lib\maven3\bin\mvn.cmd' `
    -DskipTests package
if ($LASTEXITCODE -ne 0) { throw 'Maven packaging failed' }

docker compose -f compose.yaml -f compose.schema-registry.yaml `
    up -d --build postgres order-service
curl.exe --fail --silent --show-error http://localhost:8080/actuator/health
```

Use your own Java 21 and Maven paths if they differ. Wait for `UP` before
running the smoke tests. The build skips tests because this step packages
the application for a separate running-system check.

### Smoke test 1 — Publish V1 and V2 JSON directly to Kafka

This test exercises the actual Spring Kafka deserializer and consumer.
It sends a V1 payload that omits `currency` and a V2 payload with `USD`.
Each record uses the order ID as its Kafka key and carries Spring's
`__TypeId__` header. This path starts at Kafka and bypasses the HTTP API
and outbox.

```powershell
$v1Event = @{
    eventId     = [guid]::NewGuid().ToString()
    orderId     = [guid]::NewGuid().ToString()
    customerId  = 'schema-smoke-v1'
    totalAmount = 49.90
    occurredAt  = [DateTime]::UtcNow.ToString('o')
}
$v2Event = $v1Event.Clone()
$v2Event.eventId = [guid]::NewGuid().ToString()
$v2Event.orderId = [guid]::NewGuid().ToString()
$v2Event.customerId = 'schema-smoke-v2'
$v2Event.currency = 'USD'

$typeHeader = '__TypeId__:com.example.orderservice.order.OrderCreated'
$records = foreach ($event in @($v1Event, $v2Event)) {
    "$typeHeader|$($event.orderId)|$($event | ConvertTo-Json -Compress)"
}
$records | docker compose -f compose.yaml -f compose.schema-registry.yaml `
    exec -T kafka /opt/kafka/bin/kafka-console-producer.sh `
    --bootstrap-server kafka:9092 --topic orders.created.v1 `
    --property parse.headers=true --property 'headers.delimiter=|' `
    --property parse.key=true --property 'key.separator=|'

docker compose exec -T postgres psql -U orders -d orders -c "
    SELECT event_id, customer_id, total_amount
    FROM order_projection
    WHERE event_id IN ('$($v1Event.eventId)', '$($v2Event.eventId)')
    ORDER BY customer_id;"
```

Look for one projection per event ID. In the lab, this step sent producer
records directly and queried the projection. That query cannot show the
currency because `order_projection` has no currency column. To verify
what the API wrote to the outbox, use the second smoke test.

### Smoke test 2 — Submit both variants through HTTP and check the outbox

The first request omits `currency` and the second supplies `USD`. Use the
returned event IDs to join each outbox record to its consumer projection.

```powershell
$ordersUrl = 'http://localhost:8080/orders'
$withoutCurrency = @{
    customerId = 'http-schema-smoke-v1'
    totalAmount = 49.90
} | ConvertTo-Json
$withCurrency = @{
    customerId = 'http-schema-smoke-v2'
    totalAmount = 49.90
    currency = 'USD'
} | ConvertTo-Json

$v1Response = Invoke-RestMethod -Method Post -Uri $ordersUrl `
    -ContentType 'application/json' -Body $withoutCurrency
$v2Response = Invoke-RestMethod -Method Post -Uri $ordersUrl `
    -ContentType 'application/json' -Body $withCurrency

docker compose exec -T postgres psql -U orders -d orders -c "
    SELECT o.event_id,
           o.payload ->> 'customerId' AS customer_id,
           COALESCE(o.payload ->> 'currency', '(unknown)') AS currency,
           o.published_at,
           (p.event_id IS NOT NULL) AS projected
    FROM outbox_event o
    LEFT JOIN order_projection p ON p.event_id = o.event_id
    WHERE o.event_id IN ('$($v1Response.eventId)', '$($v2Response.eventId)')
    ORDER BY customer_id;"
```

The HTTP smoke test passed. The outbox returned `(unknown)` for the request
without currency and `USD` for the request that supplied it. Both rows had
a `published_at` timestamp and a matching projection (`projected = t`).
If the relay is still catching up, rerun the query after a few seconds.

Together, the checks cover different boundaries. The Registry checked the
Avro contract, the first smoke test exercised JSON consumption from Kafka,
and the second verified HTTP → outbox → Kafka → PostgreSQL for both request
variants. The application did not look up schemas in the registry at runtime.

## Completed outcome

- Verified that production `OrderCreated` reads historical JSON without a
  currency and that `POST /orders` preserves a supplied currency in the
  PostgreSQL outbox JSON.
- Observed that renaming `totalAmount` can leave the old reader without an
  amount even when JSON deserialization succeeds.
- Registered the V1 Avro schema under the local
  `orders-created-schema-lab-value` subject and set its compatibility to
  `FULL`.
- The registry accepted the candidate with optional currency and a null
  default. It rejected required currency without a default with
  `READER_FIELD_MISSING_DEFAULT_VALUE`. The compatible candidate was
  registered as V2.
- The registry exercise used a separate Avro subject. The order-service
  producers and consumers continued using the existing JSON format.

## References

- [Spring Kafka JSON serialization](https://docs.spring.io/spring-kafka/reference/3.3/kafka/serdes.html)
- [Schema evolution and compatibility](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)
- [Schema Registry Docker configuration](https://docs.confluent.io/platform/current/installation/docker/config-reference.html#confluent-schema-registry-configuration)
- [Schema Registry REST API](https://docs.confluent.io/platform/current/schema-registry/develop/api.html)
