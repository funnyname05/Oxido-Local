// Demostración de RETENCIÓN (Caso 3: Kafka borra mensajes viejos).
//
//   npm run retencion                     -> tópico de demo, 300 mensajes, retención 30 s
//   npm run retencion -- --mensajes=1000 --retencionMs=20000 --segmentMs=5000
//   npm run retencion -- --cada=2 --maxEspera=120
//   npm run retencion -- --olas=1         -> publica todo de una vez (más rápido, borrado total)
//
// Publica en varias "olas" separadas por segment.ms para que el primer segmento
// expire mientras el segundo sigue vivo: así se ve un borrado PARCIAL (low sube,
// high no cambia, disponibles baja) y un consumidor nuevo arranca en el low.
// Con --olas=1 todo el tópico expira a la vez.
//
// Por qué hace falta segment.ms: Kafka borra SEGMENTOS completos, no mensajes sueltos.
// Con los valores por defecto (segment.ms = 7 días) un retention.ms corto no borra nada
// porque el segmento activo nunca se cierra. Aquí se configura un segmento corto para
// que el borrado sea visible en menos de un minuto.
//
// La tabla muestra lo que pide el caso: high no cambia, low sube y "disponibles" baja.
const { crearKafka } = require('../shared/kafka');
const { opciones, numero, dormir } = require('../shared/args');

const o = opciones(process.argv.slice(2));
const TOPIC = String(o.topic || 'pedidos.demo-retencion');
const MENSAJES = Math.max(1, numero(o.mensajes, 300));
const OLAS = Math.max(1, numero(o.olas, 2));
const RETENCION_MS = Math.max(1000, numero(o.retencionMs, 30000));
const SEGMENT_MS = Math.max(1000, numero(o.segmentMs, 10000));
const CADA = Math.max(1, numero(o.cada, 5));
const MAX_ESPERA = Math.max(CADA, numero(o.maxEspera, 180));
const PARTICIONES = Math.max(1, numero(o.particiones, 1));
const RF = Math.max(1, numero(o.rf, Number(process.env.REPLICATION_FACTOR || 1)));
const PROBAR = !o['sin-probar'] && o.probar !== 'false';

const kafka = crearKafka('retencion');
const admin = kafka.admin();

async function existeTopico(topic) {
  try {
    const { topics } = await admin.fetchTopicMetadata({ topics: [topic] });
    const t = topics.find((x) => x.name === topic);
    return Boolean(t && t.partitions.length > 0);
  } catch {
    return false;
  }
}

const CONFIGS = [
  { name: 'cleanup.policy', value: 'delete' },
  { name: 'retention.ms', value: String(RETENCION_MS) },
  { name: 'segment.ms', value: String(SEGMENT_MS) },
];

// Si el tópico ya existe no se borra: eliminar y recrear seguido deja metadatos
// inconsistentes (la eliminación es asíncrona). En su lugar se actualizan las configs
// y se vacían los registros, que deja la demo igual de limpia y es repetible.
async function configurarYVaciar() {
  await admin.alterConfigs({
    resources: [{ type: 2, name: TOPIC, configEntries: CONFIGS }],
  });

  const { topics } = await admin.fetchTopicMetadata({ topics: [TOPIC] });
  const info = topics.find((t) => t.name === TOPIC);
  if (!info || info.partitions.length === 0) {
    throw new Error(`El tópico ${TOPIC} no tiene particiones disponibles`);
  }

  await admin.deleteTopicRecords({
    topic: TOPIC,
    // offset -1 = borrar hasta el high watermark (deja el tópico vacío)
    partitions: info.partitions.map((p) => ({ partition: p.partitionId, offset: -1 })),
  });
  console.log(`Tópico ${TOPIC} ya existía: configs actualizadas y registros previos eliminados.`);
}

async function prepararTopico() {
  const fin = Date.now() + 30000;
  while (Date.now() < fin) {
    if (await existeTopico(TOPIC)) {
      await configurarYVaciar();
      return;
    }
    try {
      await admin.createTopics({
        waitForLeaders: true,
        topics: [{
          topic: TOPIC,
          numPartitions: PARTICIONES,
          replicationFactor: RF,
          configEntries: CONFIGS,
        }],
      });
      console.log(`Tópico ${TOPIC} creado (${PARTICIONES} partición(es), RF=${RF}).`);
      return;
    } catch {
      // Puede ser una eliminación anterior aún en curso: esperar y reintentar.
      await dormir(1000);
    }
  }
  throw new Error(`No se pudo preparar ${TOPIC} (¿Kafka está arriba?)`);
}

async function producir() {
  const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
  await producer.connect();
  const lote = 100;
  const porOla = Math.ceil(MENSAJES / OLAS);

  for (let ola = 0; ola < OLAS; ola++) {
    const desde = ola * porOla;
    const hasta = Math.min(MENSAJES, desde + porOla);

    for (let i = desde; i < hasta; i += lote) {
      const messages = Array.from(
        { length: Math.min(lote, hasta - i) },
        (_, j) => ({ key: 'demo', value: `mensaje ${i + j + 1}` }),
      );
      await producer.send({ topic: TOPIC, acks: -1, messages });
    }

    if (OLAS > 1 && ola < OLAS - 1) {
      console.log(`  ola ${ola + 1}/${OLAS} publicada; esperando ${SEGMENT_MS + 1000} ms para que el segmento ruede...`);
      await dormir(SEGMENT_MS + 1000);
    }
  }

  await producer.disconnect();
}

async function offsets() {
  const particiones = await admin.fetchTopicOffsets(TOPIC);
  return {
    low: particiones.reduce((s, p) => s + Number(p.low), 0),
    high: particiones.reduce((s, p) => s + Number(p.high), 0),
  };
}

async function mostrarConfigs() {
  try {
    const { resources } = await admin.describeConfigs({
      includeSynonyms: false,
      resources: [{
        type: 2, // ConfigResourceTypes.TOPIC
        name: TOPIC,
        configNames: ['retention.ms', 'segment.ms', 'cleanup.policy'],
      }],
    });
    const configs = (resources[0]?.configEntries || [])
      .map((c) => `${c.configName}=${c.configValue}`)
      .join('  ');
    console.log(`Configs aplicadas: ${configs || '(sin datos)'}`);
  } catch (e) {
    console.log(`No se pudieron leer las configs: ${e.message}`);
  }
}

// Verifica que un consumidor NUEVO arranca en el low actual (no puede leer lo borrado).
async function probarConsumidorNuevo(timeoutMs = 6000) {
  const consumer = kafka.consumer({ groupId: `retencion-prueba-${Date.now()}` });
  try {
    await consumer.connect();
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

    let primero = null;
    let resolver;
    const leido = new Promise((r) => { resolver = r; });

    await consumer.run({
      eachMessage: async ({ partition, message }) => {
        if (!primero) {
          primero = { partition, offset: Number(message.offset) };
          resolver(primero);
        }
      },
    });

    const resultado = await Promise.race([leido, dormir(timeoutMs).then(() => null)]);
    await consumer.disconnect();
    return resultado;
  } catch (e) {
    try { await consumer.disconnect(); } catch { /* ya estaba desconectado */ }
    throw e;
  }
}

async function probarYMostrar(low) {
  console.log(`\nComprobando con un consumidor nuevo (fromBeginning=true, debería arrancar en low=${low})...`);
  try {
    const primero = await probarConsumidorNuevo();
    if (primero) {
      console.log(`  primer offset leído = ${primero.offset} (partición ${primero.partition}); low actual = ${low}.`);
      console.log(primero.offset >= low
        ? `  Los offsets anteriores a ${low} ya no existen para un consumidor nuevo.`
        : '  Aviso: el offset leído es menor que el low reportado; revisa la demo.');
    } else {
      console.log('  No hay mensajes disponibles para leer en el tiempo de espera.');
    }
  } catch (e) {
    console.log(`  No se pudo probar el consumidor: ${e.message}`);
  }
  return true;
}

async function main() {
  await admin.connect();
  await prepararTopico();

  console.log(`  retention.ms=${RETENCION_MS}  segment.ms=${SEGMENT_MS}`);
  await mostrarConfigs();

  console.log(`\nPublicando ${MENSAJES} mensajes...`);
  await producir();

  console.log('\nKafka borra por segmento, así que low tarda en subir (no es instantáneo).\n');
  console.log('segundos    low     high   disponibles');

  const t0 = Date.now();
  let lowAnterior = null;
  let primeraFoto = await offsets();
  let lowFinal = primeraFoto.low;
  let highFinal = primeraFoto.high;
  let pruebaHecha = false;

  while (true) {
    const seg = Math.round((Date.now() - t0) / 1000);
    const { low, high } = await offsets();
    lowFinal = low;
    highFinal = high;

    const cambio = lowAnterior !== null && low > lowAnterior
      ? `   <- se borraron ${low - lowAnterior}`
      : '';
    console.log(
      `${String(seg).padStart(8)}  ${String(low).padStart(6)}  ${String(high).padStart(7)}  ${String(high - low).padStart(11)}${cambio}`,
    );

    lowAnterior = low;

    // Aprovecha el momento en que low ya subió pero aún quedan mensajes:
    // el consumidor nuevo debe arrancar exactamente en low, no en 0.
    if (PROBAR && !pruebaHecha && low > 0 && low < high) {
      pruebaHecha = await probarYMostrar(low);
    }

    if (low >= high) break;                  // ya no queda nada disponible
    if (seg >= MAX_ESPERA) {
      console.log(`\nSe alcanzó --maxEspera=${MAX_ESPERA}s sin que low llegara a high.`);
      console.log('Prueba con --segmentMs y --retencionMs más cortos, o revisa KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS.');
      break;
    }
    await dormir(CADA * 1000);
  }

  console.log(`\nResultado: high=${highFinal} (no cambió), low=${lowFinal} (subió), disponibles=${highFinal - lowFinal}.`);

  if (PROBAR && !pruebaHecha) {
    if (lowFinal >= highFinal) {
      console.log(`\nUn consumidor nuevo ya no recibiría nada: low=${lowFinal} y high=${highFinal}; todo lo publicado expiró.`);
    } else {
      await probarYMostrar(lowFinal);
    }
  }

  console.log(`\nEn Kafka UI: Topics -> ${TOPIC} -> Settings, y en Messages verás que el offset inicial ya no es 0.`);
}

main()
  .catch((e) => { console.error(e.message); process.exitCode = 1; })
  .finally(async () => { try { await admin.disconnect(); } catch { /* sin conexión */ } });
