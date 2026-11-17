// Monitor de consumer lag (Caso 1: escalar consumidores y ver el lag bajar).
//
//   npm run lag -- --grupo=report            -> refresca cada 2 s (Ctrl+C para salir)
//   npm run lag -- --grupo=report --cada=1   -> refresca cada segundo
//   npm run lag -- --grupo=report --una-vez  -> imprime una foto y termina
//
// lag = high (último offset del tópico) - offset confirmado por el grupo.
// Si el grupo todavía no confirmó nada, se usa el low (inicio disponible) como base,
// igual que hace el endpoint /admin/groups/:g/lag.
const { crearKafka } = require('../shared/kafka');
const { PEDIDOS } = require('../shared/topics');
const { opciones, numero, dormir } = require('../shared/args');

const o = opciones(process.argv.slice(2));
const grupo = o.grupo || 'report';
const topic = o.topic || PEDIDOS;
const cada = Math.max(1, numero(o.cada, 2));
const unaVez = Boolean(o['una-vez'] || o.unaVez);

const admin = crearKafka('lag').admin();

async function medir() {
  const finales = await admin.fetchTopicOffsets(topic);

  let confirmados = [];
  try {
    const [offsets] = await admin.fetchOffsets({ groupId: grupo, topics: [topic] });
    confirmados = offsets ? offsets.partitions : [];
  } catch {
    confirmados = [];   // el grupo aún no existe: todo el tópico está pendiente
  }

  let miembros = 0;
  try {
    const { groups } = await admin.describeGroups([grupo]);
    miembros = groups[0] ? groups[0].members.length : 0;
  } catch {
    miembros = 0;
  }

  const particiones = finales
    .map((p) => {
      const confirmado = confirmados.find((x) => x.partition === p.partition);
      const low = Number(p.low);
      const high = Number(p.high);
      const committed = !confirmado || Number(confirmado.offset) < 0 ? low : Number(confirmado.offset);
      return {
        particion: p.partition,
        low,
        high,
        confirmado: committed,
        // Si el offset confirmado quedó por debajo del low (mensajes borrados por retención),
        // el lag real es high - committed; se acota a 0 para no mostrar negativos.
        lag: Math.max(0, high - committed),
      };
    })
    .sort((a, b) => a.particion - b.particion);

  return {
    grupo,
    topic,
    miembros,
    lagTotal: particiones.reduce((s, p) => s + p.lag, 0),
    particiones,
  };
}

async function main() {
  await admin.connect();

  if (unaVez) {
    const foto = await medir();
    console.log(JSON.stringify(foto));
    await admin.disconnect();
    return;
  }

  console.log(`Monitor de lag  grupo=${grupo}  topic=${topic}  cada ${cada}s  (Ctrl+C para salir)`);
  let activo = true;
  process.on('SIGINT', () => { activo = false; });

  while (activo) {
    try {
      const foto = await medir();
      const hora = new Date().toLocaleTimeString('es-CL');
      const detalle = foto.particiones.map((p) => `p${p.particion}=${p.lag}`).join('  ');
      console.log(`[${hora}] miembros=${foto.miembros}  lag=${String(foto.lagTotal).padStart(6)}  ${detalle}`);
    } catch (e) {
      console.error(`[${new Date().toLocaleTimeString('es-CL')}] error consultando lag: ${e.message}`);
    }
    await dormir(cada * 1000);
  }

  await admin.disconnect();
}

main().catch((e) => { console.error(e.message); process.exit(1); });
