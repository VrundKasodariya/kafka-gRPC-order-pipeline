# Event-Driven Order Saga

A microservices project that demonstrates a **distributed order workflow** using **gRPC**, **Kafka**, and **Node.js**.

The system accepts orders via gRPC, publishes domain events to Kafka, authorizes payments, reserves inventory, and projects a readable order timeline. The order service exposes a **live browser dashboard** (Server-Sent Events) to watch the saga unfold in real-time.

## 🏗️ Architecture

```
┌─────────────────┐
│   gRPC Client   │
│  (client.js)    │
└────────┬────────┘
         │
         v
    ┌─────────────────────────────────────────┐
    │       Order Service (Port 50051)        │
    │  • gRPC API for order operations         │
    │  • Order projection & state management   │
    │  • Live dashboard (http://localhost:3000)│
    │  • Kafka producer & consumer            │
    └────────┬────────────────────────────────┘
             │
             ├─► order.created ──────────────┐
             │                                │
             │                                v
             │                      ┌──────────────────────┐
             │                      │ Payment Service      │
             │                      │ • Validates payment  │
             │                      │ • Risk rules check   │
             │                      └────────┬─────────────┘
             │                               │
             ├◄─ payment.authorized ◄────────┤
             │                               │
             ├◄─ payment.declined ◄──────────┤
             │
             │       (on payment.authorized)
             │
             ├─► payment.authorized ────────┐
             │                               │
             │                               v
             │                      ┌──────────────────────┐
             │                      │ Inventory Service    │
             │                      │ • Reserves stock     │
             │                      │ • Stock validation   │
             │                      └────────┬─────────────┘
             │                               │
             ├◄─ inventory.reserved ◄────────┤
             │                               │
             └◄─ inventory.rejected ◄────────┘
```

## ✨ Key Features

- **Event-Driven Architecture**: Microservices communicate asynchronously via Kafka topics
- **Saga Pattern**: Distributed transactions with success and failure paths
- **gRPC APIs**: Type-safe, high-performance service communication
- **Status Projection**: In-memory order state with full history timeline
- **Real-Time Dashboard**: Live updates via Server-Sent Events (SSE)
- **Idempotency**: Duplicate event detection with processed event IDs
- **Configurable Kafka**: Set brokers via `KAFKA_BROKERS` environment variable
- **Separated Concerns**: Each microservice handles a specific domain

## 🎯 Services

| Service | Port | Responsibility |
|---------|------|-----------------|
| **order-service** | 50051 (gRPC)<br>3000 (Dashboard) | Order creation, saga orchestration, state projection, live dashboard |
| **payment-service** | N/A | Consumes `order.created`, validates payment, emits `payment.authorized` or `payment.declined` |
| **inventory-service** | N/A | Consumes `payment.authorized`, reserves stock, emits `inventory.reserved` or `inventory.rejected` |
| **Kafka Broker** | 9092 | Event streaming backbone (Docker container) |
| **client.js** | N/A | gRPC client that demonstrates the complete workflow with 3 scenarios |

## 🚀 Quick Start

### Prerequisites
- Node.js 18+
- Docker & Docker Compose
- npm

### Step 1: Start Kafka Broker
```bash
npm run kafka
```
Wait 10-15 seconds for Kafka to fully initialize. You'll see:
```
[broker] started
```

### Step 2: Start All Services (in separate terminals)

**Terminal 2 - Order Service:**
```bash
npm run order
```
Expected output:
```
[ORDER] Dashboard running at http://localhost:3000
[ORDER] Kafka producer+consumer connected
[ORDER] gRPC server running at 0.0.0.0:50051
```

**Terminal 3 - Payment Service:**
```bash
npm run payment
```
Expected output:
```
[PAYMENT] Kafka consumer connected
[PAYMENT] Ready to process orders
```

**Terminal 4 - Inventory Service:**
```bash
npm run inventory
```
Expected output:
```
[INVENTORY] Kafka consumer connected
[INVENTORY] Ready to process orders
```

### Step 3: Monitor the Dashboard
Open your browser to: **http://localhost:3000**

You'll see a real-time dashboard with order status and history.

### Step 4: Create Orders with Demo
In a new terminal:
```bash
npm run demo
```

Watch the orders flow through the saga in real-time on the dashboard! 🎉

## 📊 Demo Scenarios

When you run `npm run demo`, it creates and monitors 3 orders with different outcomes:

### ✅ Scenario 1: Successful Order (Chocolate x2)
```
ORDER_CREATED → PAYMENT_PENDING → PAYMENT_AUTHORIZED → 
INVENTORY_PENDING → INVENTORY_RESERVED → ORDER_COMPLETED
```
- ✅ Payment authorization succeeds
- ✅ Inventory reserved (2 units available)
- ✅ Order completes successfully

### ⚠️ Scenario 2: Inventory Failure (Keyboard x6)
```
ORDER_CREATED → PAYMENT_PENDING → PAYMENT_AUTHORIZED → 
INVENTORY_PENDING → INVENTORY_REJECTED → ORDER_FAILED
```
- ✅ Payment authorization succeeds
- ❌ Inventory rejected: Only 3 units available (requested 6)
- ❌ Order fails after payment (saga compensation triggered)

### ❌ Scenario 3: Payment Declined (Decline-Card x1)
```
ORDER_CREATED → PAYMENT_PENDING → PAYMENT_DECLINED → ORDER_FAILED
```
- ❌ Payment rejected by risk rules
- ❌ Order fails immediately (inventory never reached)

**Each scenario includes:**
- Real-time status updates on the dashboard
- Full status history with timestamps
- Proper event sequencing through Kafka
- Compensation/rollback on failure

## 📡 gRPC API

The gRPC service definition is in `proto/order.proto`.

### Service Methods

**CreateOrder**
```protobuf
rpc CreateOrder (CreateOrderRequest) returns (CreateOrderResponse);
```
Request:
```json
{
  "userId": "user123",
  "itemId": "chocolate",
  "quantity": 2
}
```
Response:
```json
{
  "orderId": "550e8400-e29b-41d4-a716-446655440000",
  "status": "ORDER_CREATED"
}
```

**GetOrder**
```protobuf
rpc GetOrder (GetOrderRequest) returns (GetOrderResponse);
```
Returns order details and full status history with timestamps.

**ListOrders**
```protobuf
rpc ListOrders (ListOrdersRequest) returns (ListOrdersResponse);
```
Returns all orders with their current status.

### Order Statuses
```
ORDER_CREATED → PAYMENT_PENDING → PAYMENT_AUTHORIZED → 
INVENTORY_PENDING → INVENTORY_RESERVED → ORDER_COMPLETED

OR

PAYMENT_DECLINED → ORDER_FAILED
INVENTORY_REJECTED → ORDER_FAILED
```

## 📈 Dashboard & Monitoring

The Order Service exposes a real-time dashboard at **http://localhost:3000**

### Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/` | GET | Interactive HTML dashboard with live order updates |
| `/orders` | GET | Current order projection as JSON |
| `/events` | GET | Server-Sent Events (SSE) stream for real-time updates |

### Dashboard Features
- **Live Order List**: Shows all orders with their current status
- **Real-Time Updates**: Updates via Server-Sent Events (no polling)
- **Status History**: Full timeline of state changes for each order
- **Timestamps**: Exact time of each status transition
- **Visual Indicators**: Color-coded status (success/failure/pending)

### Environment Variables

```bash
# Change dashboard port (default: 3000)
ORDER_DASHBOARD_PORT=3001 npm run order

# Change gRPC server port (default: 50051)
ORDER_GRPC_ADDR=localhost:50052 npm run order

# Change Kafka brokers (default: localhost:9092)
KAFKA_BROKERS=kafka1:9092,kafka2:9092,kafka3:9092 npm run order
```

## 📚 Kafka Topics

The following topics are created automatically and used for event communication:

| Topic | Producer | Consumer | Purpose |
|-------|----------|----------|---------|
| `order.created` | Order Service | Payment Service | Order creation events |
| `payment.authorized` | Payment Service | Inventory Service | Successful payment notifications |
| `payment.declined` | Payment Service | Order Service | Failed payment notifications |
| `inventory.reserved` | Inventory Service | Order Service | Successful inventory reservation |
| `inventory.rejected` | Inventory Service | Order Service | Inventory rejection (out of stock) |

## 🔧 Troubleshooting

### Port Already in Use
If you get `EADDRINUSE` errors:
```bash
# Windows
netstat -ano | findstr ":3000"
taskkill /PID <PID> /F

# macOS/Linux
lsof -i :3000
kill -9 <PID>
```

### Kafka Connection Failed
Ensure Kafka is running:
```bash
docker ps | grep kafka
```

### No Events Flowing
1. Check all three services are running
2. Verify Kafka topics exist: `docker exec kafka-grpc-broker-1 bash -c '/opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092'`
3. Check service logs for errors

## 📖 Project Structure

```
kafka-gRPC/
├── order-service/           # Order API & Saga orchestrator
│   ├── index.js            # Main server + gRPC API
│   ├── kafka.js            # Kafka producer/consumer setup
│   └── payment-service/    # Payment microservice
├── inventory-service/      # Inventory management
│   ├── index.js
│   └── kafka.js
├── proto/                  # Protocol Buffer definitions
│   └── order.proto
├── shared/                 # Shared utilities
│   └── events.js          # Event types & helpers
├── client.js              # Demo client
└── docker-compose.yml     # Kafka broker config
```

## 🚀 Ideas to Extend

- **Persistence**: Store orders in PostgreSQL or MongoDB instead of memory
- **Atomic Publishing**: Add an outbox table for transactional event publishing
- **Observability**: Integrate OpenTelemetry for distributed tracing
- **Containerization**: Add Dockerfiles for all services, orchestrate with Compose
- **Testing**: Add contract tests for protobuf and event payloads
- **API Gateway**: Add Kong or similar for API management
- **Dead Letter Queue**: Handle failed events with DLQ pattern
- **Analytics**: Store events in a data warehouse for analytics
- **Service Mesh**: Deploy with Istio for advanced networking
- **Compensation Logic**: Add explicit refund/compensation events

## 📝 License

MIT
