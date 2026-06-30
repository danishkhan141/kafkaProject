import "dotenv/config";
import express from "express";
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

const SERVICE = "inventory-service";
const PORT = toInt(process.env.PORT, 3001);
const logger = createLogger(SERVICE);

const stock = new Map([
  ["LAPTOP", { sku: "LAPTOP", name: "Laptop Pro 14", available: 5, reserved: 0 }],
  ["PHONE", { sku: "PHONE", name: "Smartphone X", available: 10, reserved: 0 }],
  ["MOUSE", { sku: "MOUSE", name: "Wireless Mouse", available: 50, reserved: 0 }],
  ["KEYBOARD", { sku: "KEYBOARD", name: "Mechanical Keyboard", available: 25, reserved: 0 }]
]);

const reservations = new Map();
const processedEventIds = new Set();

function inventorySnapshot() {
  return Array.from(stock.values()).map((item) => ({ ...item }));
}

function findShortages(items) {
  return items
    .map((item) => {
      const current = stock.get(item.sku);
      const available = current?.available ?? 0;
      return {
        sku: item.sku,
        requested: item.quantity,
        available,
        shortBy: Math.max(item.quantity - available, 0)
      };
    })
    .filter((item) => item.shortBy > 0);
}

function reserveItems(orderId, items) {
  for (const item of items) {
    const current = stock.get(item.sku);
    current.available -= item.quantity;
    current.reserved += item.quantity;
  }

  reservations.set(orderId, {
    items: items.map((item) => ({ ...item })),
    reservedAt: new Date().toISOString()
  });
}

function releaseItems(orderId) {
  const reservation = reservations.get(orderId);

  if (!reservation) {
    return null;
  }

  for (const item of reservation.items) {
    const current = stock.get(item.sku);
    current.available += item.quantity;
    current.reserved -= item.quantity;
  }

  reservations.delete(orderId);
  return reservation;
}

function commitItems(orderId) {
  const reservation = reservations.get(orderId);

  if (!reservation) {
    return null;
  }

  for (const item of reservation.items) {
    const current = stock.get(item.sku);
    current.reserved -= item.quantity;
  }

  reservations.delete(orderId);
  return reservation;
}

async function handleOrderCreated(event, producer) {
  const order = event.payload;
  const orderId = order.orderId;

  if (reservations.has(orderId)) {
    logger.info("Reservation already exists", { orderId });
    return;
  }

  const shortages = findShortages(order.items);

  if (shortages.length > 0) {
    await sendEvent(producer, {
      topic: TOPICS.INVENTORY,
      type: EVENT_TYPES.INVENTORY_REJECTED,
      source: SERVICE,
      key: orderId,
      traceId: event.traceId,
      correlationId: event.correlationId,
      causationId: event.eventId,
      payload: {
        orderId,
        customerId: order.customerId,
        items: order.items,
        totalAmount: order.totalAmount,
        reason: "INSUFFICIENT_STOCK",
        shortages
      }
    });
    logger.info("Rejected reservation", { orderId, shortages });
    return;
  }

  reserveItems(orderId, order.items);

  await sendEvent(producer, {
    topic: TOPICS.INVENTORY,
    type: EVENT_TYPES.INVENTORY_RESERVED,
    source: SERVICE,
    key: orderId,
    traceId: event.traceId,
    correlationId: event.correlationId,
    causationId: event.eventId,
    payload: {
      orderId,
      customerId: order.customerId,
      items: order.items,
      totalAmount: order.totalAmount,
      payment: order.payment
    }
  });

  logger.info("Reserved inventory", { orderId });
}

async function handlePaymentFailed(event, producer) {
  const payment = event.payload;
  const reservation = releaseItems(payment.orderId);

  if (!reservation) {
    logger.info("No reservation to release", { orderId: payment.orderId });
    return;
  }

  await sendEvent(producer, {
    topic: TOPICS.INVENTORY,
    type: EVENT_TYPES.INVENTORY_RELEASED,
    source: SERVICE,
    key: payment.orderId,
    traceId: event.traceId,
    correlationId: event.correlationId,
    causationId: event.eventId,
    payload: {
      orderId: payment.orderId,
      customerId: payment.customerId,
      items: reservation.items,
      reason: "PAYMENT_FAILED"
    }
  });

  logger.info("Released inventory after payment failure", {
    orderId: payment.orderId
  });
}

async function handlePaymentSucceeded(event, producer) {
  const payment = event.payload;
  const reservation = commitItems(payment.orderId);

  if (!reservation) {
    logger.info("No reservation to commit", { orderId: payment.orderId });
    return;
  }

  await sendEvent(producer, {
    topic: TOPICS.INVENTORY,
    type: EVENT_TYPES.INVENTORY_COMMITTED,
    source: SERVICE,
    key: payment.orderId,
    traceId: event.traceId,
    correlationId: event.correlationId,
    causationId: event.eventId,
    payload: {
      orderId: payment.orderId,
      customerId: payment.customerId,
      items: reservation.items,
      reason: "PAYMENT_SUCCEEDED"
    }
  });

  logger.info("Committed inventory after payment success", {
    orderId: payment.orderId
  });
}

async function handleEvent(event, producer) {
  if (processedEventIds.has(event.eventId)) {
    logger.info("Skipping duplicate event", { eventId: event.eventId });
    return;
  }

  switch (event.eventType) {
    case EVENT_TYPES.ORDER_CREATED:
      await handleOrderCreated(event, producer);
      break;
    case EVENT_TYPES.PAYMENT_FAILED:
      await handlePaymentFailed(event, producer);
      break;
    case EVENT_TYPES.PAYMENT_SUCCEEDED:
      await handlePaymentSucceeded(event, producer);
      break;
    default:
      return;
  }

  processedEventIds.add(event.eventId);
}

async function start() {
  const app = express();
  app.use(express.json());

  const producer = await createProducer(SERVICE);
  const consumer = await createConsumer(SERVICE, `${SERVICE}-workers`);

  app.get("/health", (_req, res) => {
    res.json({ service: SERVICE, status: "ok" });
  });

  app.get("/inventory", (_req, res) => {
    res.json({
      inventory: inventorySnapshot(),
      reservations: Array.from(reservations.entries()).map(([orderId, value]) => ({
        orderId,
        ...value
      }))
    });
  });

  app.post("/inventory/restock", (req, res) => {
    const sku = String(req.body?.sku ?? "").trim().toUpperCase();
    const quantity = Number(req.body?.quantity);

    if (!sku || !Number.isInteger(quantity) || quantity <= 0) {
      return res.status(400).json({
        message: "sku and a positive integer quantity are required"
      });
    }

    const current = stock.get(sku) ?? {
      sku,
      name: sku,
      available: 0,
      reserved: 0
    };
    current.available += quantity;
    stock.set(sku, current);

    return res.status(202).json(current);
  });

  await consumer.subscribe({ topic: TOPICS.ORDERS, fromBeginning: false });
  await consumer.subscribe({ topic: TOPICS.PAYMENTS, fromBeginning: false });
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      let event;

      try {
        event = parseMessage(message);
        await retry(() => handleEvent(event, producer), {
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

