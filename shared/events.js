const Topics = Object.freeze({
  ORDER_CREATED: "order.created",
  PAYMENT_AUTHORIZED: "payment.authorized",
  PAYMENT_DECLINED: "payment.declined",
  INVENTORY_RESERVED: "inventory.reserved",
  INVENTORY_REJECTED: "inventory.rejected",
});

const OrderStatus = Object.freeze({
  ORDER_CREATED: "ORDER_CREATED",
  PAYMENT_PENDING: "PAYMENT_PENDING",
  PAYMENT_AUTHORIZED: "PAYMENT_AUTHORIZED",
  PAYMENT_DECLINED: "PAYMENT_DECLINED",
  INVENTORY_PENDING: "INVENTORY_PENDING",
  INVENTORY_RESERVED: "INVENTORY_RESERVED",
  INVENTORY_REJECTED: "INVENTORY_REJECTED",
  ORDER_COMPLETED: "ORDER_COMPLETED",
  ORDER_FAILED: "ORDER_FAILED",
});

function kafkaBrokers() {
  return (process.env.KAFKA_BROKERS || "localhost:9092")
    .split(",")
    .map((broker) => broker.trim())
    .filter(Boolean);
}

function now() {
  return new Date().toISOString();
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function parseEvent(message) {
  const raw = message.value ? message.value.toString() : "{}";
  return JSON.parse(raw);
}

function buildEvent(type, payload) {
  return {
    eventId: `${type}-${Date.now()}-${Math.random().toString(16).slice(2)}`,
    type,
    occurredAt: now(),
    ...payload,
  };
}

module.exports = {
  Topics,
  OrderStatus,
  buildEvent,
  kafkaBrokers,
  now,
  parseEvent,
  sleep,
};
