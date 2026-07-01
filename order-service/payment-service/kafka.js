const { Kafka } = require("kafkajs");
const { kafkaBrokers } = require("../shared/events");

const kafka = new Kafka({
  clientId: "payment-service",
  brokers: kafkaBrokers(),
});

const consumer = kafka.consumer({ groupId: "payment-group" });
const producer = kafka.producer();

module.exports = { consumer, producer };
