const { producer, consumer, connectKafka } = require("./kafka");
const grpc = require("@grpc/grpc-js");
const protoLoader = require("@grpc/proto-loader");
const { randomUUID } = require("crypto");
const path = require("path");
const {
  OrderStatus,
  Topics,
  buildEvent,
  now,
  parseEvent,
} = require("../shared/events");

const PROTO_PATH = path.join(__dirname, "..", "proto", "order.proto");
const packageDef = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});
const ordersProto = grpc.loadPackageDefinition(packageDef).orders;

const ordersDB = new Map();

function toGrpcOrder(order) {
  if (!order) return null;

  return {
    orderId: order.orderId,
    userId: order.userId,
    itemId: order.itemId,
    quantity: order.quantity,
    status: order.status,
    history: order.history,
    createdAt: order.createdAt,
    updatedAt: order.updatedAt,
  };
}

function appendStatus(order, status, note) {
  const changedAt = now();
  order.status = status;
  order.updatedAt = changedAt;
  order.history.push({ status, note, changedAt });
  return order;
}

function validateOrderRequest({ userId, itemId, quantity }) {
  if (!userId || !itemId) return "userId and itemId are required";
  if (!Number.isInteger(quantity) || quantity <= 0) {
    return "quantity must be a positive integer";
  }
  return null;
}

async function publishOrderCreated(order) {
  const event = buildEvent("OrderCreated", {
    orderId: order.orderId,
    userId: order.userId,
    itemId: order.itemId,
    quantity: order.quantity,
  });

  await producer.send({
    topic: Topics.ORDER_CREATED,
    messages: [{ key: order.orderId, value: JSON.stringify(event) }],
  });
}

async function CreateOrder(call, callback) {
  const validationError = validateOrderRequest(call.request);
  if (validationError) {
    return callback({
      code: grpc.status.INVALID_ARGUMENT,
      message: validationError,
    });
  }

  const orderId = randomUUID();
  const createdAt = now();
  const order = {
    orderId,
    userId: call.request.userId,
    itemId: call.request.itemId,
    quantity: call.request.quantity,
    status: OrderStatus.ORDER_CREATED,
    history: [],
    createdAt,
    updatedAt: createdAt,
  };

  appendStatus(order, OrderStatus.ORDER_CREATED, "Order accepted by gRPC API");
  appendStatus(order, OrderStatus.PAYMENT_PENDING, "Published payment authorization request");
  ordersDB.set(orderId, order);

  try {
    await publishOrderCreated(order);
    console.log(`[ORDER] Created ${orderId} for ${order.quantity} x ${order.itemId}`);
    callback(null, { orderId, status: order.status });
  } catch (err) {
    appendStatus(order, OrderStatus.ORDER_FAILED, "Could not publish order.created event");
    console.error("[ORDER] Failed to publish order.created", err);
    callback({
      code: grpc.status.UNAVAILABLE,
      message: "Kafka is unavailable; order was not dispatched",
    });
  }
}

function GetOrder(call, callback) {
  const order = ordersDB.get(call.request.orderId);
  if (!order) {
    return callback({
      code: grpc.status.NOT_FOUND,
      message: `Order ${call.request.orderId} was not found`,
    });
  }

  callback(null, toGrpcOrder(order));
}

function ListOrders(call, callback) {
  const orders = Array.from(ordersDB.values()).map(toGrpcOrder);
  callback(null, { orders });
}

function applySagaEvent(topic, event) {
  const order = ordersDB.get(event.orderId);
  if (!order) {
    console.warn(`[ORDER] Ignored ${topic}; order ${event.orderId} is unknown`);
    return;
  }

  if (topic === Topics.PAYMENT_AUTHORIZED) {
    appendStatus(order, OrderStatus.PAYMENT_AUTHORIZED, "Payment authorization succeeded");
    appendStatus(order, OrderStatus.INVENTORY_PENDING, "Waiting for inventory reservation");
  }

  if (topic === Topics.PAYMENT_DECLINED) {
    appendStatus(order, OrderStatus.PAYMENT_DECLINED, event.reason || "Payment declined");
    appendStatus(order, OrderStatus.ORDER_FAILED, "Saga stopped before inventory reservation");
  }

  if (topic === Topics.INVENTORY_RESERVED) {
    appendStatus(order, OrderStatus.INVENTORY_RESERVED, "Inventory reservation succeeded");
    appendStatus(order, OrderStatus.ORDER_COMPLETED, "Order saga completed");
  }

  if (topic === Topics.INVENTORY_REJECTED) {
    appendStatus(order, OrderStatus.INVENTORY_REJECTED, event.reason || "Inventory rejected");
    appendStatus(order, OrderStatus.ORDER_FAILED, "Saga requires compensation/refund");
  }

  ordersDB.set(event.orderId, order);
  console.log(`[ORDER] ${event.orderId} -> ${order.status} via ${topic}`);
}

async function startOrderStatusConsumer() {
  await Promise.all([
    consumer.subscribe({ topic: Topics.PAYMENT_AUTHORIZED, fromBeginning: false }),
    consumer.subscribe({ topic: Topics.PAYMENT_DECLINED, fromBeginning: false }),
    consumer.subscribe({ topic: Topics.INVENTORY_RESERVED, fromBeginning: false }),
    consumer.subscribe({ topic: Topics.INVENTORY_REJECTED, fromBeginning: false }),
  ]);

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      try {
        applySagaEvent(topic, parseEvent(message));
      } catch (err) {
        console.error(`[ORDER] Failed to process ${topic}`, err);
      }
    },
  });
}

async function main() {
  await connectKafka();
  await startOrderStatusConsumer();

  const server = new grpc.Server();
  server.addService(ordersProto.OrderService.service, {
    CreateOrder,
    GetOrder,
    ListOrders,
  });

  const addr = process.env.ORDER_GRPC_ADDR || "0.0.0.0:50051";
  server.bindAsync(addr, grpc.ServerCredentials.createInsecure(), () => {
    console.log(`[ORDER] gRPC server running at ${addr}`);
    server.start();
  });
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
