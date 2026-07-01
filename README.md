# Event-Driven Order Saga

A resume-ready microservices project that demonstrates a distributed order workflow with **gRPC**, **Kafka**, and **Node.js**.

The system accepts orders over gRPC, publishes domain events to Kafka, authorizes payment, reserves inventory, and projects a readable order timeline back into the order service.

## Architecture

```text
gRPC client
    |
    v
order-service -- order.created --> payment-service
    ^                              |
    |                              v
    |                       payment.authorized
    |                              |
    |                              v
    +-- inventory.reserved -- inventory-service
    +-- payment.declined
    +-- inventory.rejected
```

## What This Shows

- Event-driven microservice communication with Kafka topics.
- A saga-style workflow with success and failure paths.
- gRPC API design with typed protobuf statuses.
- In-memory order projection with a status history timeline.
- Configurable Kafka brokers through `KAFKA_BROKERS`.
- Small services with separated responsibilities.

## Services

- `order-service`: gRPC API, order creation, order lookup, and saga state projection.
- `payment-service`: consumes `order.created` and emits `payment.authorized` or `payment.declined`.
- `inventory-service`: consumes `payment.authorized` and emits `inventory.reserved` or `inventory.rejected`.
- `client.js`: runs a demo with completed, inventory-failed, and payment-failed orders.

## Run Locally

Start Kafka:

```bash
npm run kafka
```

Start each service in its own terminal:

```bash
npm run order
npm run payment
npm run inventory
```

Run the demo client:

```bash
npm run demo
```

## Demo Scenarios

The demo submits three orders:

- `chocolate x2`: completes successfully.
- `keyboard x6`: payment succeeds but inventory rejects because stock is low.
- `decline-card x1`: payment is declined by the payment worker.

## API

The protobuf contract lives in `proto/order.proto`.

- `CreateOrder`: creates an order and starts the saga.
- `GetOrder`: returns current status and full status history.
- `ListOrders`: returns all in-memory orders.

## Ideas To Extend

- Persist orders in PostgreSQL or MongoDB.
- Add an outbox table so Kafka publishing is atomic with order creation.
- Add OpenTelemetry traces across gRPC and Kafka boundaries.
- Add Dockerfiles for all services and run everything through Compose.
- Add contract tests for protobuf and event payloads.
