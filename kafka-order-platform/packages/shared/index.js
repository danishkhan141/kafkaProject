import { Kafka, logLevel } from "kafkajs";
import { randomUUID } from "node:crypto";

export const TOPICS = Object.freeze({
  ORDERS: "orders.v1",
  INVENTORY: "inventory.v1",
  PAYMENTS: "payments.v1",
  DEAD_LETTERS: "dead-letters.v1"
});

export const EVENT_TYPES = Object.freeze({
  ORDER_CREATED: "order.created",
  INVENTORY_RESERVED: "inventory.reserved",
  INVENTORY_REJECTED: "inventory.rejected",
  INVENTORY_RELEASED: "inventory.released",
  INVENTORY_COMMITTED: "inventory.committed",
  PAYMENT_SUCCEEDED: "payment.succeeded",
  PAYMENT_FAILED: "payment.failed",
  DEAD_LETTERED: "message.dead-lettered"
});

export function brokersFromEnv() {
  return (process.env.KAFKA_BROKERS ?? "localhost:9094")
    .split(",")
    .map((broker) => broker.trim())
    .filter(Boolean);
}

export function createKafka(clientId) {
  return new Kafka({
    clientId,
    brokers: brokersFromEnv(),
    logLevel: logLevel.INFO,
    retry: {
      initialRetryTime: 300,
      retries: 8
    }
  });
}

export async function createProducer(clientId) {
  const producer = createKafka(clientId).producer({
    allowAutoTopicCreation: false,
    idempotent: true,
    maxInFlightRequests: 1
  });

  await producer.connect();
  return producer;
}

export async function createConsumer(clientId, groupId) {
  const consumer = createKafka(clientId).consumer({
    groupId,
    allowAutoTopicCreation: false
  });

  await consumer.connect();
  return consumer;
}

export async function sendEvent(producer, options) {
  const {
    topic,
    type,
    source,
    key,
    payload,
    traceId = randomUUID(),
    correlationId = traceId,
    causationId = null,
    headers = {}
  } = options;

  const event = {
    eventId: randomUUID(),
    eventType: type,
    eventVersion: 1,
    occurredAt: new Date().toISOString(),
    source,
    traceId,
    correlationId,
    causationId,
    partitionKey: key,
    payload
  };

  await producer.send({
    topic,
    acks: -1,
    messages: [
      {
        key,
        value: JSON.stringify(event),
        headers: {
          eventType: type,
          source,
          traceId,
          correlationId,
          ...headers
        }
      }
    ]
  });

  return event;
}

export function parseMessage(message) {
  return JSON.parse(message.value.toString("utf8"));
}

export async function publishDeadLetter(producer, source, failedEvent, error) {
  const failedPayload = failedEvent?.payload ?? {};
  const key = failedEvent?.partitionKey ?? failedPayload.orderId ?? randomUUID();

  return sendEvent(producer, {
    topic: TOPICS.DEAD_LETTERS,
    type: EVENT_TYPES.DEAD_LETTERED,
    source,
    key,
    traceId: failedEvent?.traceId,
    correlationId: failedEvent?.correlationId,
    causationId: failedEvent?.eventId,
    payload: {
      failedEvent,
      error: {
        name: error?.name ?? "Error",
        message: error?.message ?? String(error)
      }
    }
  });
}

export async function retry(operation, options = {}) {
  const {
    retries = 3,
    delayMs = 300,
    logger = console,
    label = "operation"
  } = options;

  let lastError;

  for (let attempt = 1; attempt <= retries; attempt += 1) {
    try {
      return await operation(attempt);
    } catch (error) {
      lastError = error;
      logger.warn(`${label} failed on attempt ${attempt}/${retries}: ${error.message}`);

      if (attempt < retries) {
        await sleep(delayMs * attempt);
      }
    }
  }

  throw lastError;
}

export function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function toInt(value, fallback) {
  const parsed = Number.parseInt(value, 10);
  return Number.isFinite(parsed) ? parsed : fallback;
}

export function createLogger(service) {
  const write = (level, message, meta) => {
    const line = {
      time: new Date().toISOString(),
      level,
      service,
      message,
      ...(meta ? { meta } : {})
    };

    console.log(JSON.stringify(line));
  };

  return {
    info: (message, meta) => write("info", message, meta),
    warn: (message, meta) => write("warn", message, meta),
    error: (message, meta) => write("error", message, meta)
  };
}

export async function shutdownGracefully(resources, logger) {
  for (const resource of resources) {
    if (!resource) {
      continue;
    }

    try {
      if (typeof resource.close === "function") {
        await new Promise((resolve) => resource.close(resolve));
      } else if (typeof resource.disconnect === "function") {
        await resource.disconnect();
      }
    } catch (error) {
      logger?.error("Error during shutdown", { error: error.message });
    }
  }
}

