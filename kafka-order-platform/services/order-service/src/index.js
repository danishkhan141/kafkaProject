import "dotenv/config";
import express from "express";
import { randomUUID } from "node:crypto";
import {
  createConsumer,
  createLogger,
  createProducer,
  EVENT_TYPES,
  parseMessage,
  publishDeadLetter,
  retry,
  sendEvent,
  shutdownGracefully,
  TOPICS,
  toInt
} from "@kafka-demo/shared";

const SERVICE = "order-service";
const PORT = toInt(process.env.PORT, 3000);
const logger = createLogger(SERVICE);

const orders = new Map();
const idempotencyKeys = new Map();
const processedEventIds = new Set();

function validateOrder(body) {
  const errors = [];

  if (!body?.customerId || typeof body.customerId !== "string") {
    errors.push("customerId is required");
  }

  if (!Array.isArray(body?.items) || body.items.length === 0) {
    errors.push("items must contain at least one line item");
  }

  const items = Array.isArray(body?.items)
    ? body.items.map((item) => ({
        sku: String(item.sku ?? "").trim().toUpperCase(),
        quantity: Number(item.quantity),
        unitPrice: Number(item.unitPrice)
      }))
    : [];

  for (const [index, item] of items.entries()) {
    if (!item.sku) {
      errors.push(`items[${index}].sku is required`);
    }
    if (!Number.isInteger(item.quantity) || item.quantity <= 0) {
      errors.push(`items[${index}].quantity must be a positive integer`);
    }
    if (!Number.isFinite(item.unitPrice) || item.unitPrice < 0) {
      errors.push(`items[${index}].unitPrice must be a non-negative number`);
    }
  }

  if (errors.length > 0) {
    return { errors };
  }

  const totalAmount = items.reduce(
    (sum, item) => sum + item.quantity * item.unitPrice,
    0
  );

  return {
    value: {
      customerId: body.customerId,
      items,
      totalAmount,
      payment: {
        method: body.payment?.method ?? "card",
        shouldFail: Boolean(body.payment?.shouldFail)
      }
    }
  };
}

function appendHistory(order, event) {
  order.history.push({
    eventId: event.eventId,
    eventType: event.eventType,
    source: event.source,
    at: event.occurredAt
  });
  order.updatedAt = new Date().toISOString();
}

function projectionFor(orderId, payload) {
  if (!orders.has(orderId)) {
    orders.set(orderId, {
      orderId,
      customerId: payload.customerId,
      items: payload.items ?? [],
      totalAmount: payload.totalAmount,
      status: "UNKNOWN",
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
      history: []
    });
  }

  return orders.get(orderId);
}

async function handleStatusEvent(event) {
  if (processedEventIds.has(event.eventId)) {
    logger.info("Skipping duplicate event", { eventId: event.eventId });
    return;
  }

  const payload = event.payload ?? {};
  const orderId = payload.orderId;

  if (!orderId) {
    throw new Error(`Event ${event.eventType} is missing payload.orderId`);
  }

  const order = projectionFor(orderId, payload);

  switch (event.eventType) {
    case EVENT_TYPES.INVENTORY_RESERVED:
      order.inventoryStatus = "RESERVED";
      if (order.paymentStatus !== "SUCCEEDED") {
        order.status = "INVENTORY_RESERVED";
      }
      break;
    case EVENT_TYPES.INVENTORY_REJECTED:
      order.status = "CANCELLED";
      order.inventoryStatus = "REJECTED";
      order.cancellationReason = payload.reason;
      break;
    case EVENT_TYPES.INVENTORY_RELEASED:
      order.status = "CANCELLED";
      order.inventoryStatus = "RELEASED";
      order.cancellationReason = payload.reason;
      break;
    case EVENT_TYPES.INVENTORY_COMMITTED:
      order.status = "READY_TO_SHIP";
      order.inventoryStatus = "COMMITTED";
      break;
    case EVENT_TYPES.PAYMENT_SUCCEEDED:
      order.paymentStatus = "SUCCEEDED";
      order.paymentId = payload.paymentId;
      order.status = order.inventoryStatus === "COMMITTED" ? "READY_TO_SHIP" : "PAID";
      break;
    case EVENT_TYPES.PAYMENT_FAILED:
      order.paymentStatus = "FAILED";
      order.paymentFailureReason = payload.reason;
      if (order.status !== "CANCELLED") {
        order.status = "PAYMENT_FAILED";
      }
      break;
    default:
      return;
  }

  appendHistory(order, event);
  processedEventIds.add(event.eventId);
  logger.info("Updated order projection", {
    orderId,
    status: order.status,
    eventType: event.eventType
  });
}

async function start() {
  const app = express();
  app.use(express.json());

  const producer = await createProducer(SERVICE);
  const consumer = await createConsumer(SERVICE, `${SERVICE}-status-projection`);

  app.get("/health", (_req, res) => {
    res.json({ service: SERVICE, status: "ok" });
  });

  app.get("/orders", (_req, res) => {
    res.json(Array.from(orders.values()));
  });

  app.get("/orders/:orderId", (req, res) => {
    const order = orders.get(req.params.orderId);

    if (!order) {
      return res.status(404).json({ message: "Order not found" });
    }

    return res.json(order);
  });

  app.post("/orders", async (req, res) => {
    const idempotencyKey = req.get("Idempotency-Key");

    if (idempotencyKey && idempotencyKeys.has(idempotencyKey)) {
      const existingOrder = orders.get(idempotencyKeys.get(idempotencyKey));
      return res.status(200).json({
        duplicate: true,
        orderId: existingOrder.orderId,
        status: existingOrder.status
      });
    }

    const validation = validateOrder(req.body);

    if (validation.errors) {
      return res.status(400).json({ errors: validation.errors });
    }

    const orderId = randomUUID();
    const traceId = req.get("X-Trace-Id") ?? randomUUID();
    const now = new Date().toISOString();
    const order = {
      orderId,
      ...validation.value,
      status: "ORDER_RECEIVED",
      createdAt: now,
      updatedAt: now,
      history: []
    };

    orders.set(orderId, order);

    try {
      const event = await sendEvent(producer, {
        topic: TOPICS.ORDERS,
        type: EVENT_TYPES.ORDER_CREATED,
        source: SERVICE,
        key: orderId,
        traceId,
        payload: order
      });

      appendHistory(order, event);

      if (idempotencyKey) {
        idempotencyKeys.set(idempotencyKey, orderId);
      }

      return res.status(201).json({
        orderId,
        status: order.status,
        eventId: event.eventId,
        traceId,
        links: {
          self: `/orders/${orderId}`
        }
      });
    } catch (error) {
      order.status = "EVENT_PUBLISH_FAILED";
      logger.error("Failed to publish order.created", {
        orderId,
        error: error.message
      });

      return res.status(503).json({
        message: "Order was accepted locally, but the Kafka event was not published",
        orderId
      });
    }
  });

  await consumer.subscribe({ topic: TOPICS.INVENTORY, fromBeginning: false });
  await consumer.subscribe({ topic: TOPICS.PAYMENTS, fromBeginning: false });
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      let event;

      try {
        event = parseMessage(message);
        await retry(() => handleStatusEvent(event), {
          retries: 3,
          delayMs: 250,
          logger,
          label: `${topic}[${partition}]`
        });
      } catch (error) {
        logger.error("Status event failed, sending to DLT", {
          error: error.message,
          topic,
          offset: message.offset
        });
        await publishDeadLetter(producer, SERVICE, event, error);
      }
    }
  });

  const server = app.listen(PORT, () => {
    logger.info(`HTTP server listening on port ${PORT}`);
  });

  const shutdown = async () => {
    logger.info("Shutting down");
    await shutdownGracefully([server, consumer, producer], logger);
    process.exit(0);
  };

  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
}

start().catch((error) => {
  logger.error("Fatal startup error", { error: error.message });
  process.exit(1);
});
