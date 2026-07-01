const { Kafka } = require("kafkajs");
const { kafkaBrokers } = require("../shared/events");

const kafka = new Kafka({
  clientId: "inventory-service",
  brokers: kafkaBrokers(),
});

const consumer = kafka.consumer({ groupId: "inventory-group" });
const producer = kafka.producer();

module.exports = { consumer, producer };
