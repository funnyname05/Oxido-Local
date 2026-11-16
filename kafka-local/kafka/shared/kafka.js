const { Kafka, logLevel } = require('kafkajs');

// Un broker:      KAFKA_BROKERS=localhost:9092                         (por defecto)
// Clúster de 3:   KAFKA_BROKERS=localhost:9092,localhost:9093,localhost:9094
const brokers = (process.env.KAFKA_BROKERS
  || 'localhost:9092').split(',');

function crearKafka(clientId) {
  return new Kafka({
    clientId,                // ej: 'report-service'
    brokers,
    logLevel: logLevel.WARN, // INFO muestra mucho detalle; WARN deja la consola limpia para la demo
    retry: {
      initialRetryTime: 300,
      retries: 8,
    },
  });
}

module.exports = { crearKafka };
