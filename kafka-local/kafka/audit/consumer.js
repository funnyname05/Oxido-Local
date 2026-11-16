// Servicio audit (groupId = audit)
// Recibe los MISMOS eventos que report, con su propio offset (otro grupo).
//  1. Guarda cada evento en una "tabla" (en memoria) para armar el timeline de cada pedido.
//  2. Publica un registro legible en audit.timeline: quién / qué / cuándo / desde dónde.
// Publicar en audit.timeline es una decisión de negocio de ESTE servicio, por eso el
// productor vive aquí y no en shared/.
const { Partitioners } = require('kafkajs');
const { iniciarConsumidor } = require('../shared/consumidor');
const { crearKafka } = require('../shared/kafka');
const { AUDIT_TIMELINE } = require('../shared/topics');

const GROUP_ID = process.env.GROUP_ID || 'audit';
const PROCESS_DELAY_MS = Number(process.env.PROCESS_DELAY_MS ?? process.env.PROCESO_MS ?? 0);
const VERBOSE = process.env.VERBOSE !== 'false';

const tabla = new Map();         // eventId -> evento (solo lectura / append)
const publicados = new Set();    // eventId ya publicados en audit.timeline -> idempotencia

const dormir = (ms) => (ms > 0 ? new Promise((r) => setTimeout(r, ms)) : Promise.resolve());

const productor = crearKafka(`${GROUP_ID}-timeline`).producer({
  idempotent: true,
  maxInFlightRequests: 1,
  createPartitioner: Partitioners.DefaultPartitioner,
});

// "quién / qué / cuándo / desde dónde"
function registroTimeline(evento) {
  return {
    pedidoId: evento.pedidoId,
    quien: `${evento.actor.usuarioId} (${evento.actor.rol})`,
    que: evento.tipo,
    cuando: evento.fecha,
    desdeDonde: evento.canal,
    eventId: evento.eventId,
  };
}

async function procesar(evento, contexto = {}) {
  await dormir(PROCESS_DELAY_MS);

  // Guardar es idempotente; publicar solo una vez por eventId (si el envío falla y el
  // evento se reintenta, no queda duplicado en la tabla ni se pierde en el timeline).
  if (!tabla.has(evento.eventId)) tabla.set(evento.eventId, evento);
  if (publicados.has(evento.eventId)) return;          // duplicado: ya está en el timeline

  const registro = registroTimeline(evento);
  const correlationId = contexto.headers?.correlationId;
  await productor.send({
    topic: AUDIT_TIMELINE,
    acks: -1,
    messages: [{
      key: evento.pedidoId,
      value: JSON.stringify(registro),
      headers: correlationId ? { correlationId } : {},
    }],
  });
  publicados.add(evento.eventId);

  if (VERBOSE) {
    console.log(`   timeline ${registro.pedidoId}: ${registro.quien} -> ${registro.que} (desde ${registro.desdeDonde})`);
  }
}

async function main() {
  await productor.connect();
  await iniciarConsumidor({
    clientId: `${GROUP_ID}-service`,
    groupId: GROUP_ID,
    procesar,
    alCerrar: () => productor.disconnect(),
  });
}

if (require.main === module) {
  main().catch((e) => { console.error(e); process.exit(1); });
}

module.exports = { procesar, tabla, registroTimeline, productor };
