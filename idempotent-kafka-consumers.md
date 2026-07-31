# Idempotent Kafka Consumers: A Dedupe Cache Is Not Correctness

Kafka gives you at-least-once delivery. Every tutorial says so, and every engineer nods, and then a surprising number of consumers get written as if it said exactly-once.

Your consumer will see the same message twice. Not rarely — routinely, during ordinary operations:

- A consumer group rebalances mid-batch and the new owner replays from the last committed offset
- Your consumer processes a record, then crashes in the gap before committing
- A producer retries after a timeout on a write that actually succeeded
- Someone resets an offset to reprocess a bad window and catches good records in the blast radius

I work on a telecom order management platform where a single broadband order moves through submission, delivery, activation, upgrade, contract extension, and termination — each step a Kafka event, each step touching billing and provisioning systems that charge real money. Redelivery there isn't a theoretical concern. It's Tuesday.

This tutorial builds a consumer that survives it. The main argument is one I had to learn the hard way: **a deduplication cache is a performance optimization, not a correctness mechanism.** Correctness has to live in the state transition itself.

## The pattern that looks right and isn't

Here's the fix most teams reach for first:

```java
@KafkaListener(topics = "order-events")
public void handle(OrderEvent event) {
    if (processedRepo.existsByEventId(event.eventId())) {
        return;                                    // already did this one
    }
    applyEvent(event);
    processedRepo.save(new Processed(event.eventId()));
}
```

Two independent problems.

**It races.** Two consumers in the group — or one consumer with concurrency > 1 — can both pass the `exists` check before either writes. Check-then-act across a network boundary is not atomic. Under normal load you'll never see it; during a rebalance, when redelivery volume spikes, you will.

**It lies about ordering.** Deduplication only answers "have I seen this event ID." It says nothing about whether applying this event *now* makes sense. If an `ORDER_ACTIVATED` event is redelivered after the order has already been terminated, dedupe by ID correctly skips the duplicate — but if the duplicate arrives with a *different* event ID (producer retry generating a fresh ID, a common misconfiguration), you'll happily reactivate a terminated order.

So: dedupe is worth having, but build the guarantee somewhere sturdier.

## Step 1: Partition by aggregate ID

Before any deduplication, get ordering right. Kafka guarantees ordering **within a partition**, not within a topic. If events for order `A-1001` land on three different partitions, three consumers process them concurrently and the ordering guarantee you thought you had doesn't exist.

Key every event by the aggregate it belongs to:

```java
@Component
public class OrderEventProducer {

    private final KafkaTemplate<String, OrderEvent> template;

    public void publish(OrderEvent event) {
        // key = orderId -> all events for one order share a partition
        template.send("order-events", event.orderId(), event);
    }
}
```

This one line buys you sequential processing per order while keeping parallelism across orders. It's the cheapest correctness win available and it's routinely missed.

Consumer side, set concurrency to at most your partition count:

```yaml
spring:
  kafka:
    consumer:
      group-id: order-processor
      enable-auto-commit: false
      auto-offset-reset: earliest
      isolation-level: read_committed
    listener:
      ack-mode: manual
      concurrency: 6          # <= partition count
```

`enable-auto-commit: false` with `ack-mode: manual` matters. Auto-commit acknowledges on a timer, which means it can commit offsets for records you haven't finished processing — turning at-least-once into at-most-once without telling you.

## Step 2: Make the state transition the guarantee

This is the core of it. Instead of "apply this event," write "move from the state I expect to the state this event implies, and fail if the current state isn't what I expected."

That's a compare-and-swap, and in SQL it's a conditional `UPDATE`:

```java
public interface OrderRepository extends JpaRepository<Order, String> {

    @Modifying
    @Query("""
        UPDATE Order o
           SET o.status = :toStatus,
               o.updatedAt = :now,
               o.version = o.version + 1
         WHERE o.id = :orderId
           AND o.status IN :fromStatuses
        """)
    int transition(String orderId,
                   OrderStatus toStatus,
                   Collection<OrderStatus> fromStatuses,
                   Instant now);
}
```

The method returns the number of rows updated. Zero means the order wasn't in an acceptable source state — which is exactly what a redelivered event looks like, and also exactly what an out-of-order event looks like. One code path handles both.

Define the legal transitions explicitly:

```java
public enum OrderStatus {
    SUBMITTED, IN_DELIVERY, ACTIVATED, UPGRADED, TERMINATED;

    private static final Map<OrderStatus, Set<OrderStatus>> ALLOWED_FROM = Map.of(
        IN_DELIVERY, EnumSet.of(SUBMITTED),
        ACTIVATED,   EnumSet.of(IN_DELIVERY),
        UPGRADED,    EnumSet.of(ACTIVATED, UPGRADED),
        TERMINATED,  EnumSet.of(SUBMITTED, IN_DELIVERY, ACTIVATED, UPGRADED)
    );

    public Set<OrderStatus> allowedFrom() {
        return ALLOWED_FROM.getOrDefault(this, Set.of());
    }
}
```

Now a redelivered `ACTIVATED` event finds the order already in `ACTIVATED`, which isn't in `allowedFrom()`, so the update matches zero rows and nothing happens. **No dedupe table was consulted.** The transition is idempotent by construction.

Note `UPGRADED` allows `UPGRADED` as a source — some transitions are legitimately repeatable, and you should be deliberate about which.

## Step 3: Add dedupe as a fast path, not a gate

Now that correctness is handled, a dedupe cache earns its place: it lets you skip expensive downstream work (a provisioning API call, a billing write) without hitting the database at all.

Redis with a TTL. But **where** you write the marker relative to the transaction boundary is the whole ballgame, and it's easy to get wrong in a way that passes every test you're likely to write.

Here's the version I wrote first:

```java
@Transactional
public void handle(OrderEvent event) {
    String key = "evt:" + event.eventId();
    if (Boolean.TRUE.equals(redis.hasKey(key))) return;

    int updated = orders.transition(/* ... */);
    if (updated == 0) { redis.opsForValue().set(key, "1", TTL); return; }

    provisioning.notify(event.orderId(), target);
    redis.opsForValue().set(key, "1", TTL);        // <-- still inside the transaction
}
```

**Redis does not participate in your database transaction.** So consider the sequence where the conditional `UPDATE` succeeds, the provisioning call succeeds, the Redis marker is written, and then the commit fails — a connection reset, a lock timeout, a deadlock victim. The database rolls back. The Redis marker survives.

Kafka redelivers the message. The fast path finds the marker, concludes the event is already handled, and returns. **The transition never happened and never will.** Silent data loss, and your dedupe cache caused it.

I reproduced this with a small simulation before believing it. Same input, two implementations:

```
marker inside tx:      attempt1=rolled-back  attempt2=skipped  -> DATA LOST
marker after commit:   attempt1=rolled-back  attempt2=applied  -> recovered
```

There's a second problem in that snippet too: `provisioning.notify` is an outbound HTTP call sitting inside a `@Transactional` block, holding a database connection open for the duration of a network round trip. Under load that's how you exhaust a connection pool.

Both problems have the same fix — **shrink the transaction to just the database write, and do side effects and cache writes after it commits:**

```java
@Service
@RequiredArgsConstructor
public class OrderEventHandler {

    private static final Duration DEDUPE_TTL = Duration.ofHours(24);

    private final StringRedisTemplate redis;
    private final OrderTransitionService transitions;   // @Transactional lives in here
    private final ProvisioningClient provisioning;

    /** NOT @Transactional. */
    public void handle(OrderEvent event) {
        String key = "evt:" + event.eventId();

        // fast path only — a miss here is not authoritative
        if (Boolean.TRUE.equals(redis.hasKey(key))) {
            log.debug("skipping known event {}", event.eventId());
            return;
        }

        OrderStatus target = event.targetStatus();

        // transaction opens and commits entirely inside this call
        boolean applied = transitions.apply(event.orderId(), target);

        if (!applied) {
            log.info("no-op for {} on order {} — already applied or out of order",
                     event.eventId(), event.orderId());
            redis.opsForValue().set(key, "1", DEDUPE_TTL);
            return;
        }

        provisioning.notify(event.orderId(), target);   // after commit, guarded above
        redis.opsForValue().set(key, "1", DEDUPE_TTL);  // after commit
    }
}

@Service
@RequiredArgsConstructor
class OrderTransitionService {

    private final OrderRepository orders;

    @Transactional
    boolean apply(String orderId, OrderStatus target) {
        return orders.transition(orderId, target, target.allowedFrom(), Instant.now()) > 0;
    }
}
```

Now if the commit fails, `apply` throws, nothing downstream runs, no marker is written, and redelivery retries cleanly. If the provisioning call fails *after* commit, redelivery finds the order already transitioned, gets a no-op, and — this is the honest limitation — **skips the provisioning call.** At-least-once delivery plus a non-transactional side effect means you get at-most-once side effects unless you add an outbox. If the downstream call is critical, write it to an outbox table inside the same transaction and publish from there. That's a longer article.

The general rule: **you want the failure mode that produces extra work, not the one that produces missing work.** A marker written before the work completes inverts that.

The TTL is a deliberate bound. You are not building a permanent ledger of every event ID; you're covering the window in which redelivery is plausible. 24 hours comfortably exceeds any realistic rebalance or retry window, and it keeps Redis memory flat.

## Step 4: Commit only after the transaction settles

```java
@KafkaListener(topics = "order-events", containerFactory = "orderKafkaListenerFactory")
public void onMessage(OrderEvent event, Acknowledgment ack) {
    try {
        handler.handle(event);
        ack.acknowledge();
    } catch (TransientException e) {
        log.warn("transient failure for {}, will be redelivered", event.eventId());
        // no ack -> Kafka redelivers. The state guard makes this safe.
    } catch (Exception e) {
        log.error("permanent failure for {}", event.eventId(), e);
        deadLetter.send(event, e);
        ack.acknowledge();                  // don't block the partition forever
    }
}
```

The distinction between transient and permanent is worth being explicit about. A transient failure (downstream timeout) should redeliver — and now redelivery is safe. A permanent failure (malformed payload, unknown order) should go to a dead-letter topic and be acknowledged, because an un-acked poison record blocks its partition indefinitely. Consumer lag on one partition while five others run fine is a specific and confusing outage to debug; save yourself the trip.

## Step 5: Test redelivery on purpose

The failure path is the one that regresses. Test it directly with an embedded broker:

```java
@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = "order-events")
class RedeliveryTest {

    @Autowired OrderEventProducer producer;
    @Autowired OrderRepository orders;
    @MockBean ProvisioningClient provisioning;

    @Test
    void duplicateActivationIsANoOp() {
        orders.save(new Order("A-1001", OrderStatus.IN_DELIVERY));
        OrderEvent activate = OrderEvent.of("evt-1", "A-1001", OrderStatus.ACTIVATED);

        producer.publish(activate);
        producer.publish(activate);          // same event, twice

        await().atMost(5, SECONDS).untilAsserted(() -> {
            assertThat(orders.findById("A-1001").orElseThrow().getStatus())
                .isEqualTo(OrderStatus.ACTIVATED);
            verify(provisioning, times(1)).notify(eq("A-1001"), any());
        });
    }

    @Test
    void staleEventAfterTerminationIsRejected() {
        orders.save(new Order("A-1002", OrderStatus.TERMINATED));

        // different event id — dedupe cache cannot save us here
        producer.publish(OrderEvent.of("evt-99", "A-1002", OrderStatus.ACTIVATED));

        await().during(2, SECONDS).untilAsserted(() ->
            assertThat(orders.findById("A-1002").orElseThrow().getStatus())
                .isEqualTo(OrderStatus.TERMINATED));
        verifyNoInteractions(provisioning);
    }
}
```

The second test is the one that justifies the whole design. It uses a *fresh event ID*, so the dedupe cache is useless — and the state guard still rejects the transition. If you had only built dedupe, that test fails and a terminated customer order gets reactivated in production.

## What this costs

Honest accounting:

- **One extra write per event** (the Redis marker). Cheap, and it saves a downstream call on duplicates.
- **Explicit transition tables.** More upfront design than "just apply the delta," and you'll revise them as the domain grows. This is the real cost, and it's worth it — the table doubles as documentation of what your system actually permits.
- **Concurrency bounded by partition count.** Scaling throughput means adding partitions, which for a keyed topic means planning ahead; repartitioning breaks key-to-partition affinity.
- **Redis as a dependency.** But only for the fast path. If Redis is down, you lose deduplication and keep correctness — a fail-open cache in front of a fail-safe guarantee, which is the right way round.

## The takeaway

Ordered from most to least important:

1. **Key events by aggregate ID.** Ordering guarantees are per-partition, not per-topic.
2. **Make state transitions conditional on the current state.** A conditional `UPDATE` returning zero rows handles both duplicates and out-of-order events through one path.
3. **Use dedupe to skip work, never to establish correctness.** Set the marker *after the transaction commits*, with a TTL.
4. **Keep the transaction to the database write only.** A cache write or an HTTP call inside `@Transactional` either loses data on rollback or exhausts your connection pool — usually both, eventually.
5. **Separate transient from permanent failures.** Redeliver the first, dead-letter the second, never leave a partition blocked.
6. **Write the redelivery test with a different event ID.** It's the test that proves your guarantee doesn't depend on the cache.

Kafka's at-least-once delivery isn't a limitation to work around. It's a contract that tells you exactly what your consumer has to tolerate. Build for it and redelivery stops being an incident category.

---

**About the author** — SungSim Yang is a backend engineer with seven years in Java and Python. He currently works on a global telecom BSS platform, building order lifecycle services across microservices, Kafka event pipelines, and Kubernetes. Before that he built corporate valuation systems at a securities pricing firm and the Korea Exchange index platform. CKA and AWS Certified Developer — Associate. Based in Seoul.
