# Lesson 14 — Outbox observability

Use PostgreSQL, Micrometer, and the existing Spring Boot Actuator endpoint
to observe the relay during normal operation, a local Kafka outage, and recovery.

## Exercise A — Measure the backlog in PostgreSQL

Run this query against the Docker PostgreSQL database. Use the same pending
filter as the relay.

```sql
SELECT COUNT(*) AS pending_count,
       MIN(created_at) AS oldest_pending_at,
       COALESCE(
           EXTRACT(EPOCH FROM (statement_timestamp() - MIN(created_at))),
           0
       )::double precision AS oldest_pending_seconds
FROM outbox_event
WHERE published_at IS NULL
  AND event_type = 'OrderCreated';
```

An empty queue returns a count and age of zero, with no oldest timestamp.
The age tells you how long the oldest eligible row has been waiting.
Compare samples over time. A growing count and age suggest that work is
arriving faster than the relay is completing it.

Add a read-only repository method that queries this snapshot. Test an empty
queue and a mix of pending and published rows. Give the fixtures explicit
`created_at` values and use an age range in the assertion.

## Exercise B — Expose the metrics

- Register gauges named `outbox.pending.count` and
  `outbox.pending.oldest.age`. Give the age gauge a base unit of seconds.
  Read them at `/actuator/metrics/{meterName}`.
- Add `outbox.relay.publish.failures` as a counter. Increment it once for
  each relay send attempt that throws, completes exceptionally, or times out
  while waiting. Keep errors from the database update distinct.
- Treat the gauges as shared database measurements. If several app instances
  report the same database backlog, summing their values overcounts it.
- For the local lab, reading PostgreSQL when a gauge is sampled is sufficient.
  For frequent sampling or a large queue, discuss refreshing a shared snapshot
  on an interval so the observation queries do not add load on every scrape.

## Exercise C — Observe an outage and recovery

1. Run Spring on Windows and Kafka and PostgreSQL in Docker using the
   Session 13 smoke-test setup. Leave the relay enabled.
2. Record the normal gauge values and the failure counter.
3. Stop only the local Kafka service with `docker compose stop kafka`.
   Submit a few valid orders while PostgreSQL is still available. Record the
   HTTP results and sample the gauges twice. The failure counter can take
   time to move because the relay waits for the send result.
4. Restore Kafka with `docker compose start kafka`. Watch the backlog and age
   return to their baseline as the relay catches up. The failure counter retains
   its accumulated value for the life of the process.
5. Compare one submitted event ID with its outbox publication marker and
   consumer projection.

## Interview debrief

### Local outage results

| Phase | Pending count | Oldest pending age (s) | Publish failures |
| --- | ---: | ---: | ---: |
| Before | 0 | 0 | 0 |
| During | 6 | 63.888781 | 4 |
| After | 0 | 0 | 4 |

During the outage, two batches of three POST requests created six pending
events. The relay retried existing rows and recorded four failed send attempts.
After Kafka recovered, both backlog gauges returned to zero while the failure
counter stayed at four.

### Questions

- What does the age gauge tell you that the backlog count cannot?
- Why does a failure counter remain above zero after the system recovers?
- How do outbox backlog and Kafka consumer lag differ?
- What would you alert on if the product requires new orders to reach Kafka
  within one minute?

## References

- [Micrometer gauges](https://docs.micrometer.io/micrometer/reference/concepts/gauges.html)
- [Spring Boot Actuator metrics endpoint](https://docs.spring.io/spring-boot/3.5/reference/actuator/metrics.html#actuator.metrics.endpoint)
