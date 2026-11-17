// Infraestructura del consumidor: parseo, validación, reintentos y DLT.
// Cada servicio (report, audit) solo aporta su función procesar(evento, contexto):
// la lógica de negocio queda separada de la mensajería (no se mete negocio aquí).
//
// Variables de entorno:
//   FROM_BEGINNING=false  -> solo aplica si el grupo NO tiene offsets confirmados
//   BACKOFF_MS=1000       -> espera base entre reintentos (1s, 2s, 4s)
//   VERBOSE=false         -> no imprime una línea por evento (para pruebas de carga)
//   LOG_CADA=500          -> imprime avance cada N mensajes (siempre)
const { Partitioners } = require('kafkajs');
const { crearKafka } = require('./kafka');
const { validar } = require('./dto');
const { PEDIDOS, dltDe } = require('./topics');
const { definicionTopico } = require('../admin/topicos');

const BACKOFF_MS = Number(process.env.BACKOFF_MS || 1000);
const LOG_CADA = Number(process.env.LOG_CADA || 500);
const VERBOSE = process.env.VERBOSE !== 'false';
const FIN_RAFAGA_MS = 5000;   // sin mensajes durante este tiempo = terminó la ráfaga

// KafkaJS trae autoCommitInterval=null y autoCommitThreshold=null por defecto: con
// autoCommit=true los offsets SOLO se confirman al terminar un lote completo. Como un
// lote puede traer hasta 1 MB (maxBytesPerPartition), un consumidor lento tarda mucho
// en cerrar el lote y el lag parece congelado. Fijamos un intervalo y un umbral para
// que el offset avance de forma predecible y el panel de lag refleje la realidad.
const AUTOCOMMIT_MS = Number(process.env.AUTOCOMMIT_MS || 2000);
const AUTOCOMMIT_CADA = Number(process.env.AUTOCOMMIT_CADA || 100);

const dormir = (ms) => new Promise((r) => setTimeout(r, ms));

// Crea la DLT si no existe. Sin esto, un grupo nuevo (p. ej. GROUP_ID=report-v2)
// publicaría en un tópico inexistente: el productor reintenta y bloquea el eachMessage,
// el consumidor deja de mandar heartbeats y el coordinador lo expulsa del grupo.
async function asegurarDlt(kafka, topic, groupId) {
  if (typeof kafka.admin !== 'function') return;   // Kafka falso en las pruebas
  const admin = kafka.admin();
  try {
    await admin.connect();
    const existentes = await admin.listTopics();
    if (existentes.includes(topic)) return;
    await admin.createTopics({
      waitForLeaders: true,
      topics: [definicionTopico({ topic, particiones: 3, retencionDias: 30 })],
    });
    console.log(`[${groupId}] DLT creada automáticamente: ${topic}`);
  } catch (e) {
    console.warn(`[${groupId}] no se pudo asegurar la DLT ${topic}: ${e.message}`);
  } finally {
    await admin.disconnect().catch(() => {});
  }
}

async function iniciarConsumidor({
  clientId,
  groupId,
  procesar,
  fromBeginning = process.env.FROM_BEGINNING !== 'false',
  alCerrar,                       // opcional: cerrar recursos propios del servicio (ej. su productor)
  kafka = crearKafka(clientId),   // inyectable para pruebas
  senales = true,
}) {
  const consumer = kafka.consumer({ groupId });
  const dlt = kafka.producer({ createPartitioner: Partitioners.DefaultPartitioner });
  const topicDlt = dltDe(groupId);   // pedidos.eventos.<grupo>.dlt

  // ---- DLT -----------------------------------------------------------------
  // Publica el mensaje original + quién falló, cuándo y por qué.
  async function enviarADlt(message, partition, motivo, error) {
    const texto = Array.isArray(motivo) ? motivo.join(', ') : String(motivo);
    const primeraLinea = String((error && error.stack) || texto).split('\n')[0];
    try {
      await dlt.send({
        topic: topicDlt,
        acks: -1,
        messages: [{
          key: message.key,
          value: message.value,
          headers: {
            ...message.headers,
            consumidor: groupId,
            fechaError: new Date().toISOString(),
            error: primeraLinea,
            motivo: texto,
            topicOrigen: PEDIDOS,
            particionOrigen: String(partition),
            offsetOrigen: String(message.offset),
          },
        }],
      });
      console.error(`[${groupId}] -> ${topicDlt}  p${partition} off${message.offset}  motivo: ${texto}`);
    } catch (e) {
      // Si la DLT no existe (¿falta `npm run setup`?) no se bloquea la partición.
      console.error(`[${groupId}] ✖ no se pudo escribir en ${topicDlt}: ${e.message}. `
        + `Mensaje p${partition} off${message.offset} descartado (¿falta npm run setup?)`);
    }
  }

  // ---- Progreso / tiempo de procesamiento ---------------------------------------
  let procesados = 0;
  let inicio = 0;
  let timerFin = null;

  function resumen(etiqueta) {
    const seg = (Date.now() - inicio) / 1000;
    const tasa = seg > 0 ? Math.round(procesados / seg) : procesados;
    console.log(`[${groupId}] ${etiqueta}: ${procesados} mensajes en ${seg.toFixed(1)} s (${tasa} msg/s)`);
  }

  function marcarProgreso() {
    procesados++;
    if (procesados % LOG_CADA === 0) resumen('avance');
    clearTimeout(timerFin);
    timerFin = setTimeout(() => {
      resumen('fin de ráfaga');
      procesados = 0;
      inicio = 0;
    }, FIN_RAFAGA_MS);
    if (timerFin.unref) timerFin.unref();
  }

  // ---- Manejo de cada mensaje -------------------------------------------------
  async function manejar({ message, partition }) {
    if (!inicio) inicio = Date.now();

    let evento;
    try { evento = JSON.parse(message.value ? message.value.toString() : ''); }
    catch (e) { return enviarADlt(message, partition, 'JSON invalido', e); }

    const errores = validar(evento);
    if (errores.length) return enviarADlt(message, partition, errores);

    if (VERBOSE) {
      console.log(`[${groupId}] p${partition} off${message.offset}  ${evento.pedidoId}  ${evento.tipo}`);
    }

    const contexto = { partition, offset: message.offset, headers: message.headers };
    let ultimoError;
    for (let i = 1; i <= 3; i++) {                       // reintentos
      try { await procesar(evento, contexto); return; }  // negocio
      catch (e) {
        ultimoError = e;
        // Error de negocio (ej. transición inválida): reintentar no lo arregla -> DLT directo
        if (e.reintentable === false) return enviarADlt(message, partition, e.message, e);
        console.warn(`[${groupId}] intento ${i} ${evento.eventId} ${e.message}`);
        await dormir(BACKOFF_MS * 2 ** (i - 1));
      }
    }
    return enviarADlt(message, partition, 'agotados los reintentos', ultimoError);
  }

  // Muestra qué particiones le tocaron a este consumidor (útil para ver el rebalanceo)
  consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => {
    const asignadas = payload.memberAssignment[PEDIDOS] || [];
    console.log(`[${groupId}] particiones asignadas: [${asignadas.join(', ')}]`);
  });

  await consumer.connect();
  await asegurarDlt(kafka, topicDlt, groupId);
  await dlt.connect();
  await consumer.subscribe({ topic: PEDIDOS, fromBeginning });

  await consumer.run({
    // OJO: autoCommit* son opciones de run(), NO de kafka.consumer(). Si se pasan
    // al constructor se ignoran en silencio y quedan en null (commit solo al cerrar lote).
    autoCommit: true,
    autoCommitInterval: AUTOCOMMIT_MS,      // confirma como máximo cada 2 s
    autoCommitThreshold: AUTOCOMMIT_CADA,   // o cada 100 mensajes resueltos
    eachMessage: async (payload) => {
      try { await manejar(payload); }
      finally { marcarProgreso(); }
    },
  });
  // KafkaJS confirma el offset cada AUTOCOMMIT_MS o cada AUTOCOMMIT_CADA mensajes
  // (y siempre al cerrar un lote), así el lag avanza aunque el lote sea muy grande.

  // Ctrl+C: salir del grupo de forma ordenada (provoca rebalanceo inmediato)
  if (senales) {
    for (const sig of ['SIGINT', 'SIGTERM']) {
      process.on(sig, async () => {
        await consumer.disconnect();
        await dlt.disconnect();
        if (alCerrar) await alCerrar();
        process.exit(0);
      });
    }
  }

  return { consumer, dlt, topicDlt, manejar };
}

module.exports = { iniciarConsumidor };
