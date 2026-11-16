// Publicador de VOLUMEN: genera eventos v2 simulados y los publica en pedidos.eventos.
//   npm run generar                              -> 5.000 eventos (unos 1.000 pedidos)
//   npm run generar -- --eventos=2000            -> otra cantidad de eventos
//   npm run generar -- --pedidos=500 --delay=50  -> 500 pedidos completos, 50 ms entre eventos
//   npm run generar -- --lote=500 --ventana=12 --semilla=42
//
// Los eventos salen en orden cronológico (fechas simuladas en las últimas --ventana horas)
// y con key = pedidoId, así que cada pedido llega en orden a su partición.
const { Partitioners } = require('kafkajs');
const { crearKafka } = require('../shared/kafka');
const { validar } = require('../shared/dto');
const { PEDIDOS } = require('../shared/topics');
const { generarEventos } = require('./eventos');

function opciones(argv) {
  const o = {};
  for (const a of argv) {
    const m = /^--([^=]+)(?:=(.*))?$/.exec(a);
    if (m) o[m[1]] = m[2] ?? true;
  }
  return o;
}

const numero = (valor, porDefecto, nombre) => {
  if (valor === undefined) return porDefecto;
  const n = Number(valor);
  if (!Number.isFinite(n) || n < 0) throw new Error(`--${nombre} debe ser un número >= 0`);
  return n;
};

const dormir = (ms) => new Promise((r) => setTimeout(r, ms));
const mensajeDe = ({ evento, correlationId }) => ({
  key: evento.pedidoId,                    // mismo pedido, misma partición
  value: JSON.stringify(evento),
  headers: { correlationId },
});

async function main() {
  const o = opciones(process.argv.slice(2));
  const eventos = numero(o.eventos, 5000, 'eventos');
  const pedidos = o.pedidos !== undefined ? numero(o.pedidos, undefined, 'pedidos') : undefined;
  const delay = numero(o.delay, 0, 'delay');
  const lote = Math.max(1, numero(o.lote, 200, 'lote'));
  const ventanaHoras = numero(o.ventana, 24, 'ventana');
  const semilla = o.semilla !== undefined ? numero(o.semilla, undefined, 'semilla') : undefined;

  const lista = generarEventos({ eventos, pedidos, ventanaHoras, semilla });
  for (const { evento } of lista) {            // si el generador se equivoca, que falle ANTES de publicar
    const errores = validar(evento);
    if (errores.length) throw new Error(`evento generado invalido (${evento.eventId}): ${errores.join(', ')}`);
  }
  const distintos = new Set(lista.map((x) => x.evento.pedidoId)).size;
  console.log(`Generados ${lista.length} eventos de ${distintos} pedidos. `
    + (delay ? `Publicando de a uno cada ${delay} ms...` : `Publicando en lotes de ${lote}...`));

  const kafka = crearKafka('generar');
  const producer = kafka.producer({
    idempotent: true,                          // sin duplicados por reintentos de red
    maxInFlightRequests: 1,
    createPartitioner: Partitioners.DefaultPartitioner,
  });
  const admin = kafka.admin();
  await Promise.all([producer.connect(), admin.connect()]);

  // Mensajes por partición = diferencia de offsets finales antes/después
  const finales = async () => Object.fromEntries(
    (await admin.fetchTopicOffsets(PEDIDOS)).map((p) => [p.partition, Number(p.high)]));
  const antes = await finales();

  const t0 = Date.now();
  let llamadas = 0;
  let publicados = 0;
  const avisar = () => {
    if (publicados % 1000 === 0 || publicados === lista.length) {
      console.log(`  ${publicados}/${lista.length} publicados`);
    }
  };

  if (delay > 0) {
    for (const item of lista) {
      await producer.send({ topic: PEDIDOS, acks: -1, messages: [mensajeDe(item)] });
      llamadas++; publicados++; avisar();
      await dormir(delay);
    }
  } else {
    for (let i = 0; i < lista.length; i += lote) {
      const trozo = lista.slice(i, i + lote);
      await producer.send({ topic: PEDIDOS, acks: -1, messages: trozo.map(mensajeDe) });
      llamadas++; publicados += trozo.length; avisar();
    }
  }

  const seg = (Date.now() - t0) / 1000;
  const despues = await finales();
  const reparto = Object.keys(despues).map((p) => `p${p}=${despues[p] - (antes[p] || 0)}`).join('  ');

  console.log('');
  console.log(`Listo: ${publicados} eventos en ${seg.toFixed(1)} s (${Math.round(publicados / seg)} msg/s), ${llamadas} llamadas a send`);
  console.log(`Reparto por partición: ${reparto}`);
  await Promise.all([producer.disconnect(), admin.disconnect()]);
}

main().catch((e) => {
  console.error(e.message);
  if (/topic|partition|metadata/i.test(e.message)) console.error('¿Ejecutaste npm run setup para crear los tópicos?');
  process.exit(1);
});
