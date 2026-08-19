const { producer, consumer, connectKafka } = require("./kafka");
const grpc = require("@grpc/grpc-js");
const protoLoader = require("@grpc/proto-loader");
const { randomUUID } = require("crypto");
const http = require("http");
const path = require("path");
const {
  OrderStatus,
  Topics,
  buildEvent,
  now,
  parseEvent,
  sleep,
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
const processedEventIds = new Set();
const dashboardClients = new Set();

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

function orderSnapshot() {
  return Array.from(ordersDB.values()).map(toGrpcOrder);
}

function sendJson(res, statusCode, payload) {
  res.writeHead(statusCode, {
    "Content-Type": "application/json",
    "Access-Control-Allow-Origin": "*",
  });
  res.end(JSON.stringify(payload));
}

function publishDashboardEvent(type, payload) {
  const body = `event: ${type}\ndata: ${JSON.stringify(payload)}\n\n`;
  for (const client of dashboardClients) {
    client.write(body);
  }
}

function broadcastOrderUpdate(order) {
  publishDashboardEvent("orders", {
    orders: orderSnapshot(),
    changedOrder: toGrpcOrder(order),
  });
}

function dashboardHtml() {
  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Order Saga Dashboard</title>
  <style>
    :root {
      --bg: #f6f7f9;
      --ink: #17202a;
      --muted: #657080;
      --line: #d9dee7;
      --panel: #ffffff;
      --green: #15803d;
      --red: #b91c1c;
      --amber: #b45309;
      --blue: #0f5ea8;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      background: var(--bg);
      color: var(--ink);
      font-family: Inter, ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
    }
    header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 16px;
      padding: 20px 28px;
      border-bottom: 1px solid var(--line);
      background: #ffffff;
      position: sticky;
      top: 0;
      z-index: 2;
    }
    h1 { margin: 0; font-size: 24px; line-height: 1.1; letter-spacing: 0; }
    .subtitle { margin-top: 4px; color: var(--muted); font-size: 14px; }
    .status-dot {
      width: 10px;
      height: 10px;
      border-radius: 999px;
      background: var(--amber);
      display: inline-block;
    }
    .connection {
      display: inline-flex;
      align-items: center;
      gap: 8px;
      font-size: 14px;
      color: var(--muted);
      white-space: nowrap;
    }
    main {
      display: grid;
      grid-template-columns: minmax(0, 1fr) 340px;
      gap: 20px;
      padding: 20px;
      max-width: 1280px;
      margin: 0 auto;
    }
    .metrics {
      display: grid;
      grid-template-columns: repeat(4, minmax(130px, 1fr));
      gap: 12px;
      margin-bottom: 16px;
    }
    .metric, .panel {
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: 8px;
    }
    .metric { padding: 14px; }
    .metric b { display: block; font-size: 28px; }
    .metric span { color: var(--muted); font-size: 13px; }
    .panel { overflow: hidden; }
    .panel h2 {
      margin: 0;
      padding: 14px 16px;
      border-bottom: 1px solid var(--line);
      font-size: 15px;
    }
    table { width: 100%; border-collapse: collapse; table-layout: fixed; }
    th, td {
      padding: 12px 14px;
      border-bottom: 1px solid var(--line);
      text-align: left;
      font-size: 14px;
      vertical-align: top;
      overflow-wrap: anywhere;
    }
    th { color: var(--muted); font-size: 12px; text-transform: uppercase; }
    .pill {
      display: inline-flex;
      align-items: center;
      min-height: 24px;
      padding: 3px 8px;
      border-radius: 999px;
      font-size: 12px;
      font-weight: 700;
      color: #fff;
      background: var(--blue);
    }
    .done { background: var(--green); }
    .failed { background: var(--red); }
    .pending { background: var(--amber); }
    .timeline { padding: 10px 16px 16px; }
    .event {
      border-left: 3px solid var(--line);
      padding: 8px 0 8px 12px;
    }
    .event strong { display: block; font-size: 13px; }
    .event span { color: var(--muted); font-size: 12px; }
    .empty {
      padding: 32px 16px;
      color: var(--muted);
      text-align: center;
    }
    @media (max-width: 900px) {
      header { align-items: flex-start; flex-direction: column; }
      main { grid-template-columns: 1fr; padding: 12px; }
      .metrics { grid-template-columns: repeat(2, minmax(0, 1fr)); }
      th:nth-child(1), td:nth-child(1) { display: none; }
    }
  </style>
</head>
<body>
  <header>
    <div>
      <h1>Order Saga Dashboard</h1>
      <div class="subtitle">Live Kafka and gRPC workflow projection</div>
    </div>
    <div class="connection"><span class="status-dot" id="dot"></span><span id="connection">Connecting</span></div>
  </header>
  <main>
    <section>
      <div class="metrics">
        <div class="metric"><b id="total">0</b><span>Total orders</span></div>
        <div class="metric"><b id="completed">0</b><span>Completed</span></div>
        <div class="metric"><b id="failed">0</b><span>Failed</span></div>
        <div class="metric"><b id="active">0</b><span>In progress</span></div>
      </div>
      <div class="panel">
        <h2>Orders</h2>
        <table>
          <thead>
            <tr><th>Order</th><th>Item</th><th>Qty</th><th>Status</th><th>Updated</th></tr>
          </thead>
          <tbody id="orders"><tr><td class="empty" colspan="5">No orders yet</td></tr></tbody>
        </table>
      </div>
    </section>
    <aside class="panel">
      <h2>Latest Timeline</h2>
      <div id="timeline" class="timeline"><div class="empty">Run the demo to watch events arrive</div></div>
    </aside>
  </main>
  <script>
    const tbody = document.getElementById("orders");
    const timeline = document.getElementById("timeline");
    const dot = document.getElementById("dot");
    const connection = document.getElementById("connection");
    let orders = [];

    function statusClass(status) {
      if (status === "ORDER_COMPLETED") return "done";
      if (status === "ORDER_FAILED" || status.includes("DECLINED") || status.includes("REJECTED")) return "failed";
      if (status.includes("PENDING")) return "pending";
      return "";
    }

    function fmt(value) {
      return value ? new Date(value).toLocaleTimeString() : "-";
    }

    function setText(id, value) {
      document.getElementById(id).textContent = value;
    }

    function render(nextOrders, changedOrder) {
      orders = nextOrders || [];
      const completed = orders.filter((order) => order.status === "ORDER_COMPLETED").length;
      const failed = orders.filter((order) => order.status === "ORDER_FAILED").length;
      setText("total", orders.length);
      setText("completed", completed);
      setText("failed", failed);
      setText("active", orders.length - completed - failed);

      if (!orders.length) {
        tbody.innerHTML = '<tr><td class="empty" colspan="5">No orders yet</td></tr>';
        return;
      }

      tbody.replaceChildren(...orders.slice().reverse().map((order) => {
        const tr = document.createElement("tr");
        const id = document.createElement("td");
        id.textContent = order.orderId.slice(0, 8);
        const item = document.createElement("td");
        item.textContent = order.itemId;
        const qty = document.createElement("td");
        qty.textContent = order.quantity;
        const status = document.createElement("td");
        const pill = document.createElement("span");
        pill.className = "pill " + statusClass(order.status);
        pill.textContent = order.status;
        status.appendChild(pill);
        const updated = document.createElement("td");
        updated.textContent = fmt(order.updatedAt);
        tr.append(id, item, qty, status, updated);
        return tr;
      }));

      const focus = changedOrder || orders[orders.length - 1];
      timeline.replaceChildren(...focus.history.slice().reverse().map((entry) => {
        const div = document.createElement("div");
        div.className = "event";
        const strong = document.createElement("strong");
        strong.textContent = entry.status;
        const note = document.createElement("span");
        note.textContent = fmt(entry.changedAt) + " - " + entry.note;
        div.append(strong, note);
        return div;
      }));
    }

    fetch("/orders").then((res) => res.json()).then((payload) => render(payload.orders));

    const events = new EventSource("/events");
    events.addEventListener("open", () => {
      dot.style.background = "var(--green)";
      connection.textContent = "Live";
    });
    events.addEventListener("orders", (event) => {
      render(JSON.parse(event.data).orders, JSON.parse(event.data).changedOrder);
    });
    events.addEventListener("error", () => {
      dot.style.background = "var(--amber)";
      connection.textContent = "Reconnecting";
    });
  </script>
</body>
</html>`;
}

function startDashboardServer() {
  const port = Number(process.env.ORDER_DASHBOARD_PORT || 3000);
  const server = http.createServer((req, res) => {
    if (req.url === "/orders") {
      return sendJson(res, 200, { orders: orderSnapshot() });
    }

    if (req.url === "/events") {
      res.writeHead(200, {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
        Connection: "keep-alive",
        "Access-Control-Allow-Origin": "*",
      });
      res.write(
        `event: orders\ndata: ${JSON.stringify({ orders: orderSnapshot() })}\n\n`,
      );
      dashboardClients.add(res);
      req.on("close", () => dashboardClients.delete(res));
      return;
    }

    if (req.url === "/" || req.url === "/index.html") {
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
      res.end(dashboardHtml());
      return;
    }

    sendJson(res, 404, { error: "Not found" });
  });

  server.listen(port, () => {
    console.log(`[ORDER] Dashboard running at http://localhost:${port}`);
  });
}

async function connectKafkaWithRetry() {
  const maxAttempts = Number(process.env.KAFKA_CONNECT_RETRIES || 30);

  for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
    try {
      await connectKafka();
      return;
    } catch (err) {
      console.error(
        `[ORDER] Kafka connection attempt ${attempt}/${maxAttempts} failed: ${err.message}`,
      );
      if (attempt === maxAttempts) {
        throw err;
      }
      await sleep(2000);
    }
  }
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
  appendStatus(
    order,
    OrderStatus.PAYMENT_PENDING,
    "Published payment authorization request",
  );
  ordersDB.set(orderId, order);
  broadcastOrderUpdate(order);

  try {
    await publishOrderCreated(order);
    console.log(
      `[ORDER] Created ${orderId} for ${order.quantity} x ${order.itemId}`,
    );
    callback(null, { orderId, status: order.status });
  } catch (err) {
    appendStatus(
      order,
      OrderStatus.ORDER_FAILED,
      "Could not publish order.created event",
    );
    ordersDB.set(orderId, order);
    broadcastOrderUpdate(order);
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
  if (event.eventId && processedEventIds.has(event.eventId)) {
    console.log(`[ORDER] Ignored duplicate event ${event.eventId}`);
    return;
  }

  const order = ordersDB.get(event.orderId);
  if (!order) {
    console.warn(`[ORDER] Ignored ${topic}; order ${event.orderId} is unknown`);
    return;
  }

  if (event.eventId) {
    processedEventIds.add(event.eventId);
  }

  if (topic === Topics.PAYMENT_AUTHORIZED) {
    appendStatus(
      order,
      OrderStatus.PAYMENT_AUTHORIZED,
      "Payment authorization succeeded",
    );
    appendStatus(
      order,
      OrderStatus.INVENTORY_PENDING,
      "Waiting for inventory reservation",
    );
  }

  if (topic === Topics.PAYMENT_DECLINED) {
    appendStatus(
      order,
      OrderStatus.PAYMENT_DECLINED,
      event.reason || "Payment declined",
    );
    appendStatus(
      order,
      OrderStatus.ORDER_FAILED,
      "Saga stopped before inventory reservation",
    );
  }

  if (topic === Topics.INVENTORY_RESERVED) {
    appendStatus(
      order,
      OrderStatus.INVENTORY_RESERVED,
      "Inventory reservation succeeded",
    );
    appendStatus(order, OrderStatus.ORDER_COMPLETED, "Order saga completed");
  }

  if (topic === Topics.INVENTORY_REJECTED) {
    appendStatus(
      order,
      OrderStatus.INVENTORY_REJECTED,
      event.reason || "Inventory rejected",
    );
    appendStatus(
      order,
      OrderStatus.ORDER_FAILED,
      "Saga requires compensation/refund",
    );
  }

  ordersDB.set(event.orderId, order);
  broadcastOrderUpdate(order);
  console.log(`[ORDER] ${event.orderId} -> ${order.status} via ${topic}`);
}

async function startOrderStatusConsumer() {
  await Promise.all([
    consumer.subscribe({
      topic: Topics.PAYMENT_AUTHORIZED,
      fromBeginning: false,
    }),
    consumer.subscribe({
      topic: Topics.PAYMENT_DECLINED,
      fromBeginning: false,
    }),
    consumer.subscribe({
      topic: Topics.INVENTORY_RESERVED,
      fromBeginning: false,
    }),
    consumer.subscribe({
      topic: Topics.INVENTORY_REJECTED,
      fromBeginning: false,
    }),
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
  startDashboardServer();

  await connectKafkaWithRetry();
  await startOrderStatusConsumer();

  const server = new grpc.Server();
  server.addService(ordersProto.OrderService.service, {
    CreateOrder,
    GetOrder,
    ListOrders,
  });

  const addr = process.env.ORDER_GRPC_ADDR || "0.0.0.0:50051";
  server.bindAsync(addr, grpc.ServerCredentials.createInsecure(), (err) => {
    if (err) {
      console.error(`[ORDER] Failed to bind gRPC server: ${err}`);
      process.exit(1);
    }
    console.log(`[ORDER] gRPC server running at ${addr}`);
  });
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
