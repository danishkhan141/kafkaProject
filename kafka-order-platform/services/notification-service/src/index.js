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
  shutdownGracefully,
  TOPICS,
  toInt
} from "@kafka-demo/shared";

const SERVICE = "notification-service";
const PORT = toInt(process.env.PORT, 3003);
const logger = createLogger(SERVICE);

const notifications = [];
const processedEventIds = new Set();

function messageFor(event) {
  const payload = event.payload ?? {};

  switch (event.eventType) {
    case EVENT_TYPES.ORDER_CREATED:
      return `Order ${payload.orderId} was received.`;
    case EVENT_TYPES.INVENTORY_RESERVED:
      return `Inventory was reserved for order ${payload.orderId}.`;
    case EVENT_TYPES.INVENTORY_REJECTED:
      return `Order ${payload.orderId} was cancelled because stock is unavailable.`;
    case EVENT_TYPES.PAYMENT_SUCCEEDED:
      return `Payment succeeded for order ${payload.orderId}.`;
    case EVENT_TYPES.PAYMENT_FAILED:
      return `Payment failed for order ${payload.orderId}.`;
    case EVENT_TYPES.INVENTORY_RELEASED:
      return `Reserved stock was released for order ${payload.orderId}.`;
    case EVENT_TYPES.INVENTORY_COMMITTED:
      return `Order ${payload.orderId} is ready to ship.`;
    default:
      return null;
  }
}

async function handleEvent(event) {
  if (processedEventIds.has(event.eventId)) {
    logger.info("Skipping duplicate event", { eventId: event.eventId });
    return;
  }

  const message = messageFor(event);

  if (!message) {
    return;
  }

  notifications.unshift({
    notificationId: randomUUID(),
    orderId: event.payload?.orderId,
    eventId: event.eventId,
    eventType: event.eventType,
    traceId: event.traceId,
    channel: "email",
    message,
    createdAt: new Date().toISOString()
  });

  if (notifications.length > 100) {
    notifications.pop();
  }

  processedEventIds.add(event.eventId);
  logger.info("Notification recorded", {
    orderId: event.payload?.orderId,
    eventType: event.eventType
  });
}

async function start() {
  const app = express();

  const producer = await createProducer(SERVICE);
  const consumer = await createConsumer(SERVICE, `${SERVICE}-fanout`);

  app.get("/health", (_req, res) => {
    res.json({ service: SERVICE, status: "ok" });
  });

  app.get("/notifications", (req, res) => {
    const orderId = req.query.orderId;
    const result = orderId
      ? notifications.filter((notification) => notification.orderId === orderId)
      : notifications;

    res.json(result);
  });

  await consumer.subscribe({ topic: TOPICS.ORDERS, fromBeginning: false });
  await consumer.subscribe({ topic: TOPICS.INVENTORY, fromBeginning: false });
  await consumer.subscribe({ topic: TOPICS.PAYMENTS, fromBeginning: false });
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      let event;

      try {
        event = parseMessage(message);
        await retry(() => handleEvent(event), {
          retries: 3,
          delayMs: 250,
          logger,
          label: `${topic}[${partition}]`
        });
      } catch (error) {
        logger.error("Event failed, sending to DLT", {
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

