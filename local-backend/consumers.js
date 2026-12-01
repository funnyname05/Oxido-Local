const { query } = require('./db');
const { applyReportEvent } = require('./reporting');
const path = require('path');
const sharedPath = path.join(__dirname, '..', 'kafka-local', 'kafka', 'shared');
const { AUDIT_TIMELINE, PEDIDOS } = require(path.join(sharedPath, 'topics.js'));
const { Kafka, logLevel } = require('kafkajs');

const brokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',').map(s=>s.trim()).filter(Boolean);
const kafka = new Kafka({ clientId: 'local-consumers', brokers, logLevel: logLevel.NOTHING });

const EVENT_TEXT = {
  CREADO: 'fue creado',
  ACEPTADO: 'fue aceptado',
  EN_PREPARACION: 'está en preparación',
  DESPACHADO: 'fue despachado',
  ENTREGADO: 'fue entregado',
  CANCELADO: 'fue cancelado',
};
const EVENT_TYPE_LABEL = {
  PEDIDO_CREADO: 'Pedido creado',
  PEDIDO_ACEPTADO: 'Pedido aceptado',
  PEDIDO_EN_PREPARACION: 'Pedido en preparación',
  PEDIDO_DESPACHADO: 'Pedido despachado',
  PEDIDO_ENTREGADO: 'Pedido entregado',
  PEDIDO_CANCELADO: 'Pedido cancelado',
};

// ON CONFLICT DO NOTHING = el antiguo INSERT OR IGNORE de SQLite.
// columnas camelCase entre comillas dobles para que Postgres no las baje a minusculas.
const INSERT_AUDIT = `INSERT INTO audit_events
    ("eventId","orderId","eventType",at,"fromStatus","toStatus","actorEmail","actorName","actorRole","sourceIp","customerEmail","customerName","orderTotal")
  VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
  ON CONFLICT ("eventId") DO NOTHING`;
const INSERT_NOTIFICATION = `INSERT INTO notifications
    ("customerId","notificationId","orderId",status,message,"createdAt")
  VALUES ($1,$2,$3,$4,$5,$6)
  ON CONFLICT ("customerId","notificationId") DO NOTHING`;

function parseEvent(message) {
  try { return JSON.parse(message.value.toString()); } catch { return null; }
}

// Efectos locales de UN evento: proyeccion de reportes + auditoria + notificacion.
// Es idempotente (eventId) y se usa tanto desde Kafka como desde el smoke test.
async function handleEvent(e) {
  if (!e || !e.eventId || !e.pedidoId) return;

  // report aggregates (idempotent, transaccional y async)
  await applyReportEvent(e);

  // audit store
  try {
    const actor = e.actor || {};
    const order = (await query(
      'SELECT "customerEmail","customerName",total FROM orders WHERE "orderId" = $1',
      [e.pedidoId]
    )).rows[0];
    // best-effort actor email/name: for client use order customer, else use usuarioId
    const actorEmail = actor.rol === 'CLIENTE' ? (order?.customerEmail || actor.usuarioId || null) : (actor.usuarioId || null);
    const actorName = actor.rol === 'CLIENTE' ? (order?.customerName || null) : null;
    await query(INSERT_AUDIT, [
      e.eventId,
      e.pedidoId,
      e.tipo,
      e.fecha,
      e.estadoAnterior ?? null,
      e.estadoNuevo,
      actorEmail,
      actorName,
      actor.rol || null,
      null,
      order?.customerEmail || null,
      order?.customerName || null,
      order?.total ?? e.total ?? null,
    ]);
  } catch (err) { console.error('audit store err', err.message); }

  // notifications for all state changes
  try {
    const order = (await query(
      'SELECT "customerId","customerEmail" FROM orders WHERE "orderId" = $1',
      [e.pedidoId]
    )).rows[0];
    const customerId = order?.customerId || e.clienteId;
    if (customerId) {
      const shortId = String(e.pedidoId).slice(-8).toUpperCase();
      const text = EVENT_TEXT[e.estadoNuevo] || `cambió a ${e.estadoNuevo}`;
      await query(INSERT_NOTIFICATION, [
        customerId,
        e.eventId,
        e.pedidoId,
        e.estadoNuevo,
        `Tu pedido #${shortId} ${text}.`,
        e.fecha,
      ]);
    }
  } catch (err) { console.error('notif err', err.message); }

  // simulated processes
  const shortId = String(e.pedidoId).slice(-8).toUpperCase();
  console.log(`[email-sim] Pedido #${shortId} ${EVENT_TEXT[e.estadoNuevo] || e.tipo}`);
  if (e.tipo === 'PEDIDO_ACEPTADO') console.log(`[preparacion-sim] Ticket de preparación generado para pedido #${shortId}`);
  if (e.tipo === 'PEDIDO_DESPACHADO') console.log(`[boleta-sim] Boleta generada para pedido #${shortId}`);
}

async function startConsumers() {
  // single consumer group per concern? easier: one consumer reading pedidos.eventos doing all local side-effects (report agg, audit store, notifications, simulated processes)
  const consumer = kafka.consumer({ groupId: process.env.LOCAL_GROUP_ID || 'local-backend' });
  await consumer.connect();
  await consumer.subscribe({ topic: PEDIDOS, fromBeginning: true });
  await consumer.run({
    // Igual que en shared/consumidor.js: autoCommit* va en run(), no en kafka.consumer().
    autoCommit: true,
    autoCommitInterval: Number(process.env.AUTOCOMMIT_MS || 2000),
    autoCommitThreshold: Number(process.env.AUTOCOMMIT_CADA || 100),
    eachMessage: async ({ message }) => {
      await handleEvent(parseEvent(message));
    }
  });
  console.log('Kafka consumers started (local-backend group)');
  return consumer;
}

module.exports = { startConsumers, handleEvent };
