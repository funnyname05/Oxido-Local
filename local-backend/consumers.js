const path = require('path');
const { query } = require('./db');
const { applyReportEvent } = require('./reporting');

const sharedPath = path.join(__dirname, '..', 'kafka-local', 'kafka', 'shared');
const { iniciarConsumidor } = require(path.join(sharedPath, 'consumidor.js'));

const EVENT_TEXT = {
  CREADO: 'fue creado',
  ACEPTADO: 'fue aceptado',
  EN_PREPARACION: 'está en preparación',
  DESPACHADO: 'fue despachado',
  ENTREGADO: 'fue entregado',
  CANCELADO: 'fue cancelado',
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

// Efectos locales de UN evento: proyeccion de reportes + auditoria + notificacion.
// Es idempotente (eventId) y se usa tanto desde Kafka como desde el smoke test.
//
// Si algo falla, el error se propaga: iniciarConsumidor reintenta 3 veces con
// backoff y, si sigue fallando, publica el mensaje original en la DLT del grupo
// (pedidos.eventos.local-backend.dlt). Antes los catch se tragaban el error, el
// offset se confirmaba igual y el reporte/auditoria/notificacion se perdia.
async function handleEvent(e) {
  if (!e || !e.eventId || !e.pedidoId) {
    const err = new Error('Evento sin eventId o pedidoId');
    err.reintentable = false; // dato invalido: reintentar no lo arregla -> DLT
    throw err;
  }

  // report aggregates (idempotente, transaccional y async)
  await applyReportEvent(e);

  const order = (await query(
    'SELECT "customerId","customerEmail","customerName",total FROM orders WHERE "orderId" = $1',
    [e.pedidoId]
  )).rows[0];

  // audit store
  const actor = e.actor || {};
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

  // notifications for all state changes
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

  // simulated processes: igual que las Lambdas oxido-*, que solo imprimian
  const shortId = String(e.pedidoId).slice(-8).toUpperCase();
  console.log(`[email-sim] Pedido #${shortId} ${EVENT_TEXT[e.estadoNuevo] || e.tipo}`);
  if (e.tipo === 'PEDIDO_ACEPTADO') console.log(`[preparacion-sim] Ticket de preparación generado para pedido #${shortId}`);
  if (e.tipo === 'PEDIDO_DESPACHADO') console.log(`[boleta-sim] Boleta generada para pedido #${shortId}`);
}

async function startConsumers() {
  // Mismo groupId de siempre: los offsets ya confirmados se respetan.
  // El grupo real tambien gana lo que antes solo tenian report/audit:
  // validacion del contrato, 3 reintentos con backoff y DLT propia.
  const groupId = process.env.LOCAL_GROUP_ID || 'local-backend';
  const { consumer, dlt, topicDlt } = await iniciarConsumidor({
    clientId: 'local-backend',
    groupId,
    procesar: handleEvent,
    senales: false, // el proceso HTTP maneja su propio ciclo de vida
  });
  console.log(`Kafka consumers started (group ${groupId}, DLT ${topicDlt})`);
  return { consumer, dlt };
}

module.exports = { startConsumers, handleEvent };
