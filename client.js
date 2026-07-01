const grpc = require("@grpc/grpc-js");
const protoLoader = require("@grpc/proto-loader");
const path = require("path");

const PROTO_PATH = path.join(__dirname, "proto", "order.proto");
const packageDef = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true,
  enums: String,
  defaults: true,
});
const ordersProto = grpc.loadPackageDefinition(packageDef).orders;

const client = new ordersProto.OrderService(
  process.env.ORDER_SERVICE_ADDR || "localhost:50051",
  grpc.credentials.createInsecure()
);

function createOrder(order) {
  return new Promise((resolve, reject) => {
    client.CreateOrder(order, (err, response) => {
      if (err) reject(err);
      else resolve(response);
    });
  });
}

function getOrder(orderId) {
  return new Promise((resolve, reject) => {
    client.GetOrder({ orderId }, (err, response) => {
      if (err) reject(err);
      else resolve(response);
    });
  });
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function watchOrder(orderId) {
  let lastStatus = "";

  for (let attempt = 0; attempt < 8; attempt += 1) {
    const order = await getOrder(orderId);
    if (order.status !== lastStatus) {
      lastStatus = order.status;
      console.log(`  ${order.orderId} -> ${order.status}`);
    }

    if (["ORDER_COMPLETED", "ORDER_FAILED"].includes(order.status)) {
      console.table(order.history);
      return;
    }

    await sleep(600);
  }
}

async function runDemo() {
  const scenarios = [
    { userId: "u1", itemId: "chocolate", quantity: 2 },
    { userId: "u2", itemId: "keyboard", quantity: 6 },
    { userId: "u3", itemId: "decline-card", quantity: 1 },
  ];

  for (const scenario of scenarios) {
    console.log("\nCreating order:", scenario);
    const created = await createOrder(scenario);
    console.log(`  accepted -> ${created.status}`);
    await watchOrder(created.orderId);
  }
}

runDemo().catch((err) => {
  console.error(err);
  process.exit(1);
});
