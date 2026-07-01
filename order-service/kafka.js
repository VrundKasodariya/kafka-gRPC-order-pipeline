const { Kafka } = require("kafkajs");
const { kafkaBrokers } = require("../shared/events");

const kafka = new Kafka({
  clientId: "order-service",
  brokers: kafkaBrokers(),
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: "order-status-group" });

async function connectKafka() {
  await producer.connect();
  await consumer.connect();
  console.log("[ORDER] Kafka producer+consumer connected");
}

module.exports = { producer, consumer, connectKafka };
