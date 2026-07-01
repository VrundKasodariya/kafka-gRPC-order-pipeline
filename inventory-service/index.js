const { consumer, producer } = require("./kafka");
const {
  Topics,
  buildEvent,
  parseEvent,
  sleep,
} = require("../shared/events");

const stock = new Map([
  ["chocolate", 8],
  ["keyboard", 3],
  ["notebook", 25],
  ["headphones", 4],
]);

function reserveInventory(payment) {
  const currentStock = stock.get(payment.itemId) || 0;
  if (currentStock < payment.quantity) {
    return {
      reserved: false,
      reason: `Only ${currentStock} units available`,
    };
  }

  stock.set(payment.itemId, currentStock - payment.quantity);
  return { reserved: true };
}

async function publishInventoryEvent(payment) {
  const result = reserveInventory(payment);
  const topic = result.reserved ? Topics.INVENTORY_RESERVED : Topics.INVENTORY_REJECTED;
  const event = buildEvent(result.reserved ? "InventoryReserved" : "InventoryRejected", {
    orderId: payment.orderId,
    itemId: payment.itemId,
    quantity: payment.quantity,
    remainingStock: stock.get(payment.itemId) || 0,
    reason: result.reason,
  });

  await producer.send({
    topic,
    messages: [{ key: payment.orderId, value: JSON.stringify(event) }],
  });

  console.log(`[INVENTORY] ${payment.orderId} -> ${topic}`);
}

async function run() {
  await consumer.connect();
  await producer.connect();
  console.log("[INVENTORY] Kafka connected");

  await consumer.subscribe({ topic: Topics.PAYMENT_AUTHORIZED, fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ message }) => {
      try {
        const payment = parseEvent(message);
        console.log(`[INVENTORY] Reserving ${payment.quantity} x ${payment.itemId}`);
        await sleep(600);
        await publishInventoryEvent(payment);
      } catch (err) {
        console.error("[INVENTORY] Failed to process payment.authorized", err);
      }
    },
  });
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
