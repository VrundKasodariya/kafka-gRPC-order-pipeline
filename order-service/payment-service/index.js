const { consumer, producer } = require("./kafka");
const {
  Topics,
  buildEvent,
  parseEvent,
  sleep,
} = require("../shared/events");

function shouldDecline(order) {
  return order.itemId.toLowerCase().includes("decline") || order.quantity >= 10;
}

async function publishPaymentEvent(order) {
  const declined = shouldDecline(order);
  const topic = declined ? Topics.PAYMENT_DECLINED : Topics.PAYMENT_AUTHORIZED;
  const event = buildEvent(declined ? "PaymentDeclined" : "PaymentAuthorized", {
    orderId: order.orderId,
    itemId: order.itemId,
    quantity: order.quantity,
    amount: order.quantity * 499,
    currency: "INR",
    reason: declined ? "Risk rules rejected the payment" : undefined,
  });

  await producer.send({
    topic,
    messages: [{ key: order.orderId, value: JSON.stringify(event) }],
  });

  console.log(`[PAYMENT] ${order.orderId} -> ${topic}`);
}

async function run() {
  await consumer.connect();
  await producer.connect();

  console.log("[PAYMENT] Kafka connected");
  await consumer.subscribe({ topic: Topics.ORDER_CREATED, fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ message }) => {
      try {
        const order = parseEvent(message);
        console.log(`[PAYMENT] Authorizing payment for ${order.orderId}`);
        await sleep(700);
        await publishPaymentEvent(order);
      } catch (err) {
        console.error("[PAYMENT] Failed to process order.created", err);
      }
    },
  });
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
