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
  sleep,
  TOPICS,
  toInt
} from "@kafka-demo/shared";

const SERVICE = "payment-service";
const PORT = toInt(process.env.PORT, 3002);
const PAYMENT_LATENCY_MS = toInt(process.env.PAYMENT_LATENCY_MS, 500);
const logger = createLogger(SERVICE);

const payments = new Map();
const processedEventIds = new Set();

function shouldDeclinePayment(payload) {
  return payload.payment?.shouldFail === true || payload.payment?.method === "declined-card";
}

async function handleInventoryReserved(event, producer) {
  const reservation = event.payload;
  const orderId = reservation.orderId;

  if (payments.has(orderId)) {
    logger.info("Payment already processed", { orderId });
    return;
  }

  await sleep(PAYMENT_LATENCY_MS);

  const payment = {
    paymentId: randomUUID(),
    orderId,
    customerId: reservation.customerId,
    amount: reservation.totalAmount,
    method: reservation.payment?.method ?? "card",
    processedAt: new Date().toISOString()
  };

  const declined = shouldDeclinePayment(reservation);
  payment.status = declined ? "FAILED" : "SUCCEEDED";
  payment.reason = declined ? "PAYMENT_PROVIDER_DECLINED" : "APPROVED";

  payments.set(orderId, payment);

  await sendEvent(producer, {
    topic: TOPICS.PAYMENTS,
    type: declined ? EVENT_TYPES.PAYMENT_FAILED : EVENT_TYPES.PAYMENT_SUCCEEDED,
    source: SERVICE,
    key: orderId,
    traceId: event.traceId,
    correlationId: event.correlationId,
    causationId: event.eventId,
    payload: payment
  });

  logger.info("Payment processed", {
    orderId,
    status: payment.status
  });
}

async function handleEvent(event, producer) {
  if (processedEventIds.has(event.eventId)) {
    logger.info("Skipping duplicate event", { eventId: event.eventId });
    return;
  }

  if (event.eventType === EVENT_TYPES.INVENTORY_RESERVED) {
    await handleInventoryReserved(event, producer);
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

  app.get("/payments", (_req, res) => {
    res.json(Array.from(payments.values()));
  });

  app.get("/payments/:orderId", (req, res) => {
    const payment = payments.get(req.params.orderId);

    if (!payment) {
      return res.status(404).json({ message: "Payment not found" });
    }

    return res.json(payment);
  });

  await consumer.subscribe({ topic: TOPICS.INVENTORY, fromBeginning: false });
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

