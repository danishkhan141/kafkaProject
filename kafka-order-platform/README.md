# Kafka Order Platform

A small production-style Kafka microservices project for interview preparation. It models an ecommerce order flow with asynchronous events, independent services, consumer groups, partition keys, retries, dead-letter handling, and saga-style compensation.

## Architecture

```text
POST /orders
    |
    v
order-service -- order.created --> orders.v1
    |                              |
    |                              v
    |                        inventory-service
    |                              |
    |          inventory.reserved / inventory.rejected
    |                              v
    |                         inventory.v1
    |                              |
    |                              v
    |                         payment-service
    |                              |
    |               payment.succeeded / payment.failed
    |                              v
    |                          payments.v1
    |                              |
    v                              v
notification-service        inventory compensation
```

## Services

| Service | Port | Responsibility |
| --- | ---: | --- |
| order-service | 3000 | Accepts orders, publishes `order.created`, maintains an order status projection |
| inventory-service | 3001 | Reserves stock, rejects orders with insufficient stock, releases stock on payment failure |
| payment-service | 3002 | Simulates payment approval or decline after inventory reservation |
| notification-service | 3003 | Fan-out consumer that records customer-facing notifications |
| Kafka UI | 8080 | Browser UI for topics, partitions, messages, and consumer groups |

## Kafka Topics

| Topic | Partitions | Key | Events |
| --- | ---: | --- | --- |
| `orders.v1` | 3 | `orderId` | `order.created` |
| `inventory.v1` | 3 | `orderId` | `inventory.reserved`, `inventory.rejected`, `inventory.released`, `inventory.committed` |
| `payments.v1` | 3 | `orderId` | `payment.succeeded`, `payment.failed` |
| `dead-letters.v1` | 1 | failed message key | `message.dead-lettered` |

Using `orderId` as the Kafka message key keeps events for the same order on the same partition within a topic. That is the main reason this demo can discuss ordering guarantees cleanly.

## Run It

From this folder:

```bash
docker compose up --build
```

Open Kafka UI:

```text
http://localhost:8080
```

Create a successful order:

```bash
curl -X POST http://localhost:3000/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-demo-1" \
  -d '{
    "customerId": "cust-1001",
    "items": [
      { "sku": "LAPTOP", "quantity": 1, "unitPrice": 1200 },
      { "sku": "MOUSE", "quantity": 1, "unitPrice": 25 }
    ],
    "payment": { "method": "card" }
  }'
```

Create an order that fails inventory:

```bash
curl -X POST http://localhost:3000/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-demo-2" \
  -d '{
    "customerId": "cust-1002",
    "items": [
      { "sku": "LAPTOP", "quantity": 99, "unitPrice": 1200 }
    ],
    "payment": { "method": "card" }
  }'
```

Create an order that passes inventory but fails payment:

```bash
curl -X POST http://localhost:3000/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-demo-3" \
  -d '{
    "customerId": "cust-1003",
    "items": [
      { "sku": "KEYBOARD", "quantity": 1, "unitPrice": 80 }
    ],
    "payment": { "method": "card", "shouldFail": true }
  }'
```

Inspect state:

```bash
curl http://localhost:3000/orders
curl http://localhost:3001/inventory
curl http://localhost:3002/payments
curl http://localhost:3003/notifications
```

Send several example orders:

```bash
npm run sample:orders
```

## What To Study In The Code

Start with `services/order-service/src/index.js`.

1. `POST /orders` creates an order and publishes `order.created`.
2. `inventory-service` consumes `orders.v1` as a consumer group and publishes either `inventory.reserved` or `inventory.rejected`.
3. `payment-service` consumes `inventory.v1` and publishes to `payments.v1`.
4. `inventory-service` also consumes `payments.v1` to commit or release reservations. This is saga-style compensation.
5. `notification-service` consumes all business topics in its own consumer group. It receives a copy of every event without blocking the main order flow.
6. All services use retry handling and publish poison messages to `dead-letters.v1`.

## Interview Concepts Mapped To This Project

| Concept | Where it appears |
| --- | --- |
| Producer | `sendEvent` in `packages/shared/index.js` |
| Consumer group | Each service uses a different `groupId` |
| Topic partitioning | Topic creation script uses 3 partitions for business topics |
| Message key | Every business event uses `orderId` as the key |
| Ordering | Kafka preserves order per partition, not globally across all partitions |
| At-least-once delivery | Consumers are idempotent with `processedEventIds` |
| Idempotency | `Idempotency-Key` in order API and duplicate event checks in consumers |
| Eventual consistency | Order status changes asynchronously after Kafka events are processed |
| Saga pattern | Inventory reservation, payment, commit/release compensation |
| Dead-letter topic | `publishDeadLetter` writes failed messages to `dead-letters.v1` |
| Observability | Logs include service, event type, order id, trace id, and timestamps |

## Production Notes

This project intentionally uses in-memory state so the event flow is easy to understand. In a real system you would usually add:

- A database per service for durable state.
- A transactional outbox in `order-service` so the order write and Kafka publish cannot diverge.
- Schema Registry with Avro, Protobuf, or JSON Schema.
- Authentication, authorization, and encrypted Kafka listeners.
- Metrics for consumer lag, retry counts, dead-letter counts, and processing latency.
- Distributed tracing with the `traceId` already present in the event envelope.
- Horizontal scaling by running more replicas in the same consumer group.

## Local Development Without Docker Services

Install dependencies:

```bash
npm install
```

Start Kafka through Docker:

```bash
docker compose up kafka kafka-ui topic-setup
```

Then run services in separate terminals:

```bash
npm run dev:order
npm run dev:inventory
npm run dev:payment
npm run dev:notification
```

For local Node processes, use:

```bash
KAFKA_BROKERS=localhost:9094
```

On Windows PowerShell:

```powershell
$env:KAFKA_BROKERS="localhost:9094"
```

