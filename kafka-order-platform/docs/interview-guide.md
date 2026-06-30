# Kafka Interview Guide For This Project

Use this guide while reading the code and watching messages in Kafka UI.

## 1. Producer Flow

The producer flow starts in `order-service`.

- HTTP request enters `POST /orders`.
- The service validates the request and creates an order projection.
- `sendEvent` publishes `order.created` to `orders.v1`.
- The message key is `orderId`, which controls partition placement.

Interview line:

> I use the order id as the Kafka key so all events for the same order stay ordered within a topic partition.

## 2. Consumer Group Flow

Each service has its own group id:

- `inventory-service-workers`
- `payment-service-workers`
- `notification-service-fanout`
- `order-service-status-projection`

Inventory and payment are workflow consumers. Notification is a fan-out consumer. Since notification has a different group id, it receives its own copy of the same events.

Interview line:

> Kafka does not push one message to only one service globally. It delivers one copy per consumer group, and inside a group partitions are shared between instances.

## 3. Ordering

Kafka ordering is guaranteed only inside one partition. This project uses `orderId` as the key, so all `orders.v1` events for one order go to the same partition.

Important nuance:

- Ordering is not global across the whole topic.
- Ordering is not automatically guaranteed across different topics.
- This project uses a simple saga flow where each next event is caused by the previous event.

## 4. Idempotency

Kafka consumers should expect duplicates because most production Kafka apps use at-least-once processing.

This project shows idempotency in two places:

- `order-service` supports the `Idempotency-Key` HTTP header.
- Consumers keep a `processedEventIds` set to skip duplicate events.

Production version:

- Store processed event ids in the service database.
- Put a unique constraint on `eventId` or on a business id like `orderId + eventType`.

## 5. Retry And Dead Letter Topic

Each consumer handler is wrapped with `retry`. If it still fails, the service publishes a `message.dead-lettered` event to `dead-letters.v1`.

Interview line:

> I retry transient failures locally, but after a bounded number of attempts I move the message to a dead-letter topic so the partition is not blocked forever.

## 6. Saga Pattern

The business transaction crosses multiple services:

1. Order is created.
2. Inventory is reserved.
3. Payment succeeds or fails.
4. Inventory is committed or released.

There is no distributed database transaction. Kafka events coordinate the workflow.

Interview line:

> This is eventual consistency. Each service owns its own state, publishes facts, and reacts to facts from other services.

## 7. What To Open In Kafka UI

Open `http://localhost:8080` after running Docker Compose.

Check:

- Topics and partition counts.
- Messages in `orders.v1`, `inventory.v1`, and `payments.v1`.
- Consumer groups and lag.
- Message keys. They should be order ids.
- Headers. You should see event type, source, trace id, and correlation id.

## 8. Experiments

Try these in order:

1. Send one normal order and watch it become `READY_TO_SHIP`.
2. Send one order with too much quantity and watch `inventory.rejected`.
3. Send one order with `"shouldFail": true` and watch inventory release the reservation.
4. Send the same `Idempotency-Key` twice and confirm only one order is created.
5. Stop and restart one service, then observe the consumer group rebalance and continue from the last committed offsets.
