const { Kafka, Partitioners, logLevel } = require('kafkajs');
const path = require('path');

const brokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',').map(s=>s.trim()).filter(Boolean);
const kafka = new Kafka({ clientId: process.env.KAFKA_CLIENT_ID || 'local-backend', brokers, logLevel: logLevel.NOTHING });

let producer;
let connecting;
async function getProducer() {
  if (producer) return producer;
  if (connecting) return connecting;
  connecting = (async () => {
    const p = kafka.producer({ idempotent: true, maxInFlightRequests: 1, createPartitioner: Partitioners.DefaultPartitioner });
    await p.connect();
    producer = p;
    connecting = null;
    return p;
  })().catch(err => { connecting = null; throw err; });
  return connecting;
}

async function publishEvent(topic, evento, headers = {}) {
  const p = await getProducer();
  await p.send({
    topic,
    acks: -1,
    messages: [{ key: evento.pedidoId, value: JSON.stringify(evento), headers }],
  });
}

module.exports = { kafka, getProducer, publishEvent };
