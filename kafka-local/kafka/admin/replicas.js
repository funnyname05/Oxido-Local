// Líder, réplicas e ISR por partición (Caso 2: cae un broker y el clúster sigue).
//
//   npm run replicas                                   -> foto de los tópicos de negocio
//   npm run replicas -- --watch --cada=2               -> refresca hasta Ctrl+C
//   npm run replicas -- --topic=pedidos.eventos        -> solo un tópico
//   npm run replicas -- --todos                        -> incluye tópicos internos (__consumer_offsets)
//
// Con un broker caído verás:
//   - brokers=2 y las particiones que lo tenían como líder con un líder nuevo;
//   - isr con un elemento menos (SUB-REPLICADA) mientras el broker está detenido.
const { crearKafka } = require('../shared/kafka');
const { opciones, numero, dormir } = require('../shared/args');

const o = opciones(process.argv.slice(2));
const cada = Math.max(1, numero(o.cada, 3));
const watch = Boolean(o.watch);
const todos = Boolean(o.todos);

const admin = crearKafka('replicas').admin();

async function foto() {
  const cluster = await admin.describeCluster();
  const nombres = o.topic
    ? [String(o.topic)]
    : (await admin.listTopics()).filter((t) => todos || !t.startsWith('__'));

  const { topics } = await admin.fetchTopicMetadata({ topics: nombres });

  console.log(`\n=== ${new Date().toLocaleTimeString('es-CL')} ===`);
  console.log(`brokers=${cluster.brokers.length}  controlador=${cluster.controller ?? '—'}  cluster=${cluster.clusterId || '—'}`);
  console.log(`brokers: ${cluster.brokers.map((b) => `${b.nodeId}(${b.host}:${b.port})`).join('  ')}`);

  let subReplicadas = 0;

  for (const t of topics.sort((a, b) => a.name.localeCompare(b.name))) {
    console.log(`\n${t.name}`);
    for (const p of [...t.partitions].sort((a, b) => a.partitionId - b.partitionId)) {
      const ok = p.isr.length >= p.replicas.length;
      if (!ok) subReplicadas++;
      const estado = ok ? 'OK' : `SUB-REPLICADA (${p.isr.length}/${p.replicas.length})`;
      console.log(
        `  p${p.partitionId}  líder=${p.leader}  réplicas=[${p.replicas.join(',')}]  isr=[${p.isr.join(',')}]  ${estado}`,
      );
    }
  }

  if (subReplicadas > 0) {
    console.log(`\n⚠ ${subReplicadas} partición(es) con ISR incompleta: Kafka sigue sirviendo mientras quede al menos min.insync.replicas.`);
  } else {
    console.log('\nTodas las particiones tienen la ISR completa.');
  }
}

async function main() {
  await admin.connect();

  if (!watch) {
    await foto();
    await admin.disconnect();
    return;
  }

  console.log(`Monitor de réplicas cada ${cada}s (Ctrl+C para salir)`);
  let activo = true;
  process.on('SIGINT', () => { activo = false; });

  while (activo) {
    try {
      await foto();
    } catch (e) {
      console.error(`[replicas] ${e.message}`);
    }
    await dormir(cada * 1000);
  }

  await admin.disconnect();
}

main().catch((e) => { console.error(e.message); process.exit(1); });
