// Benchmark del productor (Caso 4: tuning y prueba de carga).
//
//   npm run carga -- --count=20000 --modo=simple
//   npm run carga -- --count=20000 --modo=lote
//   npm run carga -- --count=20000 --modo=lote --lingerMs=0
//   npm run carga -- --count=20000 --modo=lote --acks=0
//   npm run carga -- --count=20000 --modo=lote --acks=-1
//   npm run carga -- --count=20000 --modo=lote --compresion=none
//   npm run carga -- --count=20000 --modo=lote --compresion=gzip
//
// Por defecto publica en `pedidos.carga` (tópico de prueba) para no ensuciar
// reportes/notificaciones/auditoría del backend local. Usa --topic=pedidos.eventos
// si quieres integrar la carga con los consumidores reales.
//
// Notas de KafkaJS:
//   - No existe linger.ms: --lingerMs se emula esperando antes del último lote parcial.
//   - Un productor idempotente exige acks=-1; con acks=0/1 se desactiva la idempotencia.
//   - Compresión disponible sin codecs extra: none y gzip (snappy/lz4/zstd requieren otro paquete).
const zlib = require('zlib');
const { Partitioners, CompressionTypes } = require('kafkajs');
const { crearKafka } = require('../shared/kafka');
const { validar } = require('../shared/dto');
const { opciones, numero, dormir } = require('../shared/args');
const { generarEventos } = require('./eventos');

const COMPRESIONES = {
  none: CompressionTypes.None,
  gzip: CompressionTypes.GZIP,
};

const o = opciones(process.argv.slice(2));
const COUNT = Math.max(1, numero(o.count ?? o.eventos, 5000, 'count'));
const MODO = String(o.modo || 'lote').toLowerCase();
const LOTE = Math.max(1, numero(o.lote, 200));
const LINGER_MS = numero(o.lingerMs, 0);
const ACKS = o.acks === undefined ? -1 : Number(o.acks);
const COMPRESION = COMPRESIONES[String(o.compresion || 'none').toLowerCase()];
const TOPIC = String(o.topic || 'pedidos.carga');
const PARTICIONES = Math.max(1, numero(o.particiones, 3));
const RF = Math.max(1, numero(o.rf, Number(process.env.REPLICATION_FACTOR || 1)));
const SEMILLA = o.semilla !== undefined ? numero(o.semilla, undefined, 'semilla') : undefined;

function validarOpciones() {
  if (MODO !== 'simple' && MODO !== 'lote') {
    throw new Error('--modo debe ser simple o lote');
  }
  if (![0, 1, -1].includes(ACKS)) {
    throw new Error('--acks debe ser 0, 1 o -1');
  }
  if (COMPRESION === undefined) {
    throw new Error('--compresion soportada: none, gzip (snappy/lz4/zstd requieren un codec adicional no instalado)');
  }
}

const IDEMPOTENTE = ACKS === -1;
const kafka = crearKafka('carga');
let producer;
const admin = kafka.admin();

const dormirMs = (ms) => dormir(ms);

async function asegurarTopico() {
  const existentes = await admin.listTopics();
  if (existentes.includes(TOPIC)) return false;
  try {
    await admin.createTopics({
      waitForLeaders: true,
      topics: [{ topic: TOPIC, numPartitions: PARTICIONES, replicationFactor: RF }],
    });
  } catch (e) {
    throw new Error(`No se pudo crear ${TOPIC} (RF=${RF}): ${e.message}. Revisa REPLICATION_FACTOR y los brokers disponibles.`);
  }
  return true;
}

async function offsets() {
  return Object.fromEntries(
    (await admin.fetchTopicOffsets(TOPIC)).map((p) => [p.partition, Number(p.high)]),
  );
}

async function main() {
  validarOpciones();

  producer = kafka.producer({
    idempotent: IDEMPOTENTE,
    maxInFlightRequests: IDEMPOTENTE ? 1 : 5,
    createPartitioner: Partitioners.DefaultPartitioner,
  });

  console.log(`Generando ${COUNT} eventos...`);
  const lista = generarEventos({ eventos: COUNT, semilla: SEMILLA });
  for (const { evento } of lista) {           // fallar ANTES de publicar si un evento es inválido
    const errores = validar(evento);
    if (errores.length) throw new Error(`evento inválido (${evento.eventId}): ${errores.join(', ')}`);
  }

  const mensajes = lista.map(({ evento, correlationId }) => ({
    key: evento.pedidoId,
    value: JSON.stringify(evento),
    headers: { correlationId },
  }));

  const bytesLogicos = mensajes.reduce(
    (s, m) => s + Buffer.byteLength(m.value) + Buffer.byteLength(m.key),
    0,
  );

  await Promise.all([producer.connect(), admin.connect()]);
  if (await asegurarTopico()) {
    console.log(`Tópico ${TOPIC} creado (${PARTICIONES} particiones, RF=${RF})`);
  }

  console.log(
    `Modo=${MODO}  lote=${LOTE}  lingerMs=${LINGER_MS}  acks=${ACKS}  `
    + `compresión=${Object.keys(COMPRESIONES).find((k) => COMPRESIONES[k] === COMPRESION)}  `
    + `idempotente=${IDEMPOTENTE}`,
  );

  const antes = await offsets();
  let llamadas = 0;

  const enviar = async (loteMensajes) => {
    await producer.send({ topic: TOPIC, acks: ACKS, compression: COMPRESION, messages: loteMensajes });
    llamadas++;
    if (llamadas % 100 === 0) process.stdout.write(`  ${llamadas} lotes enviados...\r`);
  };

  const t0 = process.hrtime.bigint();

  if (MODO === 'simple') {
    for (const m of mensajes) await enviar([m]);       // un send por evento
  } else {
    let buffer = [];
    let desde = 0;
    for (const m of mensajes) {
      if (buffer.length === 0) desde = Date.now();
      buffer.push(m);
      if (buffer.length >= LOTE) {
        await enviar(buffer);
        buffer = [];
        continue;
      }
      if (LINGER_MS > 0 && Date.now() - desde >= LINGER_MS) {
        await enviar(buffer);
        buffer = [];
      }
    }
    if (buffer.length > 0) {
      if (LINGER_MS > 0) {
        const falta = LINGER_MS - (Date.now() - desde);
        if (falta > 0) await dormirMs(falta);
      }
      await enviar(buffer);
    }
  }

  const ms = Number(process.hrtime.bigint() - t0) / 1e6;
  await dormirMs(300);                                // con acks=0, dar tiempo a que el broker reciba

  const despues = await offsets();
  const reparto = Object.keys(despues)
    .sort()
    .map((p) => `p${p}=${despues[p] - (antes[p] || 0)}`)
    .join('  ');

  const porSegundo = Math.round(COUNT / (ms / 1000));
  const porLlamada = (COUNT / llamadas).toFixed(1);

  console.log('\n');
  console.log(`Enviados ${COUNT} eventos en ${(ms / 1000).toFixed(2)} s (${porSegundo} msg/s)`);
  console.log(`Llamadas a send: ${llamadas}  (media ${porLlamada} eventos/llamada)`);
  console.log(`Bytes lógicos: ${(bytesLogicos / (1024 * 1024)).toFixed(2)} MB  (${Math.round(bytesLogicos / COUNT)} B/evento)`);

  if (COMPRESION === CompressionTypes.GZIP) {
    // Estimación fuera del tiempo medido: cuánto ocuparía el JSON comprimido.
    const muestra = mensajes.slice(0, Math.min(2000, mensajes.length));
    const crudo = Buffer.concat(muestra.map((m) => Buffer.from(m.value)));
    const comprimido = zlib.gzipSync(crudo);
    console.log(
      `Estimación gzip: ${(100 * comprimido.length / crudo.length).toFixed(1)}% del tamaño original `
      + `(${(comprimido.length / 1024).toFixed(1)} KB vs ${(crudo.length / 1024).toFixed(1)} KB en ${muestra.length} eventos)`,
    );
  }

  console.log(`Reparto por partición: ${reparto || '(sin datos)'}`);
  console.log(`Tópico: ${TOPIC}`);
}

main()
  .catch((e) => { console.error(e.message); process.exitCode = 1; })
  .finally(async () => {
    if (producer) { try { await producer.disconnect(); } catch { /* sin conexión */ } }
    try { await admin.disconnect(); } catch { /* sin conexión */ }
  });
