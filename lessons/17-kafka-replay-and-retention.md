# Lesson 17 — Kafka replay and retention

Rebuild a separate PostgreSQL projection from retained `OrderCreated` events
while the live order service continues handling new orders.

## When replay is useful

A projection is a derived view built for reads. In this project,
`order_projection` can serve an order-history screen, while Kafka events
carry the facts the consumer uses to build the view. A missing or incorrect
projection can be rebuilt if the source still contains the information the
view needs.

| Scenario | Why replay |
| --- | --- |
| A consumer bug saved the wrong currency | Fix the projection logic and apply it to the original events to repair historical rows. This works if the events contain the correct currency. |
| A projection table was lost or corrupted | Recreate the tables and rebuild them from the available event history. Verify that the history reaches far enough back before relying on the result. |
| A new projection or a change to its shape | Populate a new table alongside the existing view and compare the results before switching readers. |

A consumer that simply fell behind usually resumes from its group's
committed offsets. A deliberate rebuild reads an earlier range and writes
to a separate destination. If a producer wrote the wrong value into the
original event, applying the same event again will reproduce that value
unless the rebuild has a trusted correction or another source of truth.

## How retention limits the rebuild

Kafka retains records independently of whether consumers have processed
them. For a topic with the delete cleanup policy, `retention.ms` controls
when old log segments become eligible for time-based removal.
`retention.bytes` can also limit the retained log size per partition.
Deletion happens at the segment level, so the retention period does not
act as an exact per-record expiry timer.
[Kafka topic configuration](https://kafka.apache.org/41/configuration/topic-configs/#retention.ms)

Check the earliest available offset in **each** partition before planning
a replay. A group may have committed an offset that Kafka has since
deleted. Seeking or resetting that group cannot recover the missing
records. Starting at the earliest retained position can still produce a
partial projection that looks complete, so check the required historical
coverage separately. For older history, use a source that can reconstruct
the view, such as an event archive, a suitable snapshot plus the remaining
events, or the authoritative orders database if it contains the needed
fields. When using a snapshot, record the offsets it covers so the replay
can start at the correct positions.

## Exercise A — Find the replay window

To seed the topic through the complete HTTP flow, run
`.\lessons\17-seed-replay-orders.ps1` from PowerShell. The script builds the
app, starts the four local Compose services, submits orders with and without
currency, and waits for their publication markers and consumer projections.
It shows the earliest offsets and the latest offsets before and after
seeding. Its batches are bounded because the API generates the order IDs
that Kafka uses as keys.

Start the local Kafka service if it is stopped. From the repository root,
inspect the start and end positions for each partition on
`orders.created.v1`.

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic orders.created.v1 --time earliest
docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic orders.created.v1 --time latest
```

The output is `topic:partition:offset`. Earliest is the first retained
position. Latest is the next position after the log, so a partition with
earliest `5` and latest `9` has a replay interval of `[5, 9)`. If the two
positions are equal, there are no records currently available on that
partition. Offset intervals can contain gaps.

Record the existing consumer group's committed positions separately:

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group order-service
```

A consumer uses its group's committed position when it exists and is still
valid. `auto.offset.reset=earliest` supplies a starting position when the
group has no valid commit. A brand-new group therefore starts at the
earliest retained position in each partition. That position may be above
zero after retention has removed old records.

## Exercise B — Read history with a separate group

Create a fresh group ID with a `session17-replay-` prefix. Read retained
records from the beginning with a console consumer. Include the partition
and offset in the output and identify historical JSON without `currency`
and newer JSON that supplies it, if both are still retained. Compare the
replay positions with the running application's group offsets.

## Exercise C — Build a separate projection

Give the replay consumer a separate output table and a separate
deduplication scope. For this lab, use a replay projection table and a
replay processed-event table. The normal `processed_event` table already
contains IDs consumed by the live projection, so the live deduplication
scope would skip those records during the rebuild. Use one database
transaction for the replay deduplication marker and projection write.

Use the end offsets captured before the rebuild as an exclusive boundary
for each partition. Compare the rebuilt rows with the replayed events and
confirm that the live tables and group offsets were not reset.

### What this looks like in production

Suppose the live consumer saved the wrong currency on the order-history
screen for two weeks, while the original events still contain the right
values. Fix the live consumer for future orders, then run the historical
repair as a separate operation.

1. **Define the source and replay range.** Confirm that you have the
   required history. Save the start position and exclusive cutoff for
   each partition as part of the rebuild run. To rebuild through the end
   available at launch, a coordinator can read those end offsets from
   Kafka once using `Admin.listOffsets()` with `OffsetSpec.latest()`. Keep
   the saved cutoffs when resuming the same run. Reading the latest offsets
   again would extend the rebuild as new orders arrive.
   [Kafka Admin API](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/admin/Admin.html)
   · [Kafka OffsetSpec API](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/admin/OffsetSpec.html)
2. **Build alongside the live view.** Create a new projection and its own
   processed-event table. Run the corrected projection logic in a
   temporary worker, such as a one-off ECS task. The existing service keeps
   serving traffic. The worker can reuse the same application image with
   a different entry point or configuration. Keep the replay focused on
   projection writes so historical events do not trigger charges,
   notifications, or other live side effects again.
3. **Validate the new table.** Compare both views for the same historical
   range and check the intended differences against the original events or
   another authoritative source. Record what was checked before cutover.
4. **Catch up and switch over.** New records can arrive after the saved
   cutoffs. Apply that tail to the new view before switching reads. Plan
   how future events will reach the new table, for example by running a
   replacement projector until it catches up, then pointing readers to
   its table. Verify the switch with a fresh order and keep the original
   table available during the rollout so readers can be switched back if
   needed.

### What to check after the rebuild

- **Coverage by partition.** Confirm that the replay reached every
  requested cutoff. Review the starting offsets and any failed or skipped
  records. An offset is a position, and a range may contain gaps.
- **Counts and membership.** Compare the expected distinct event IDs
  with the projection. Look for missing and unexpected IDs in both
  directions. Matching totals can hide a missing order and an extra one.
- **Field values and business rules.** Compare values such as order ID,
  customer ID, amount, and creation time where the views should agree.
  For an intentional fix, check affected rows against the original events.
  Include cases such as older events that have no currency and events
  excluded by projection rules.
- **Deduplication and isolation.** Verify that the replay's processed-event
  rows match the projection writes. Retrying with the same table pair
  should leave the already-applied event IDs with one row each. Verify
  that the live group's offsets were not reset and that live traffic
  continued to reach the live table.
- **Readiness to switch.** Verify that the new view has caught up past
  the original cutoffs and that a newly placed order appears in the view
  the application will serve.

In the first exercise, we compared only the 30 seeded orders and found
30 live rows, 30 rebuilt rows, and zero unmatched rows in either
direction. We compared event ID, order ID, customer ID, amount, and
creation time. That check measured parity for the seeded batch. The
bounded HTTP smoke test below checks a different property.

### Start a replay through HTTP

Run this from the repository root in PowerShell.

```powershell
.\lessons\17-run-bounded-replay.ps1
```

The script rebuilds and restarts the local app with the replay endpoint
enabled. It checks the saved cutoffs, creates a fresh pair of replay tables
in `session17_replay`, and sends a new order through `POST /orders`.
After the new order reaches the live projection, it calls the replay
endpoint and verifies that historical orders were rebuilt and that the new
event ID is absent from both replay tables. It prints the table names and
leaves the data in place for inspection.

The default cutoffs are the original lab's `LatestAfter` values. If you
reseed the topic, pass the new values.

```powershell
.\lessons\17-run-bounded-replay.ps1 -CutoffOffsets @{ '0' = 17; '1' = 14; '2' = 16 }
```

`POST /replays/orders` accepts an exclusive cutoff per requested partition
and the schema and names of two existing tables. For example:

```json
{
  "schema": "session17_replay",
  "processedEventTable": "processed_event",
  "projectionTable": "order_projection",
  "cutoffOffsets": { "0": 17, "1": 14, "2": 16 }
}
```

The request waits for the bounded job to complete. A dedicated consumer
starts at each requested partition's earliest retained offset and closes
after it reaches the cutoffs. It has no consumer group and commits no
offsets. The endpoint is disabled by default and accepts only the
configured replay schema. Keep the same pair of target tables when
retrying a partial run so the deduplication table can skip committed rows.
Choose a fresh pair to rebuild from scratch.

### What the replay endpoint demonstrates

The local POST is the trigger for a one-off rebuild. It supplies the
destination table pair and the exact end boundary for each requested
partition. The app uses a dedicated, manually assigned consumer, so it
can control the start and stop positions without using the live group's
committed offsets. The endpoint runs synchronously for this small local
exercise. A production job can take the same inputs from an operator or
deployment workflow and report its progress separately from the request
that started it.

For a replay through the history available at launch, the job can
capture cutoffs internally, as in the production workflow above. This
endpoint accepts explicit cutoffs so we can replay the same historical
window after more orders have arrived. A cutoff of `17` includes offsets
below `17`. If the next record has offset `17`, it belongs to the tail.

### Why the smoke test rebuilt 34 orders

The POST provides the upper bounds. Its lower bounds are the earliest
retained offsets. The seed script recorded `LatestBefore` immediately
before inserting the new orders, so that column marks the starts of
the seeded batch.

| Partition | Earliest retained | LatestBefore | LatestAfter (exclusive cutoff) | Older orders | Seeded orders |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0 | 1 | 4 | 17 | 3 | 13 |
| 1 | 8 | 8 | 14 | 0 | 6 |
| 2 | 4 | 5 | 16 | 1 | 11 |
| **Total** | | | | **4** | **30** |

Both replay tables received 34 historical rows. The smoke test first
sent a new order through `POST /orders` and waited for its live
projection, then ran the rebuild using the saved boundaries. That
order's event ID was absent from both replay tables, which proved the
bounded replay excluded it even though it was already in Kafka. A
production cutover would apply that order along with the rest of the
tail before switching readers. To rebuild **only** the 30 seeded
orders, the API would also need to accept starting offsets. For this
run those starts would be `0 → 4`, `1 → 8`, and `2 → 5`.

## Exercise D — Observe retention on a disposable topic

Create a separate local topic for the retention experiment. Publish a small
batch, record its earliest and latest positions, and observe how a short
delete-retention setting advances the earliest position after Kafka removes
eligible log segments. Compare with a new group's starting position.
Replay can read the remaining records. Rebuilding older history requires
another source, such as an archive or snapshot.

## Interview debrief

1. When does `auto.offset.reset` apply?
2. Why can earliest be greater than zero?
3. Why does a replay need separate deduplication and independent Kafka positions?
4. What can you rebuild if part of the log has expired?
5. Why did the bounded replay rebuild 34 rows when we seeded 30 orders?
6. What would you verify before switching readers to the rebuilt projection?

## References

- [Kafka consumer offset reset](https://kafka.apache.org/41/configuration/consumer-configs/#auto.offset.reset)
- [Kafka topic retention](https://kafka.apache.org/41/configuration/topic-configs/#retention.ms)
- [Kafka offset tool](https://github.com/apache/kafka/blob/4.1.0/tools/src/main/java/org/apache/kafka/tools/GetOffsetShell.java)
