// Servicio report (groupId = report)
// Calcula ventas por hora, lead time, pedidos activos por estado y productos más vendidos.
// Aquí solo está la regla de transiciones y el "pegamento"; los KPIs viven en kpis.js.
//
//   GROUP_ID=report-v2 FROM_BEGINNING=true npm run report   -> experimento de replay
//   PROCESS_DELAY_MS=12 npm run report                      -> simula una consulta lenta a BD
//   IDEMPOTENCIA=off npm run report                         -> sin protección de duplicados
const { iniciarConsumidor } = require('../shared/consumidor');
const { transicionValida } = require('../shared/estados');
const kpis = require('./kpis');

const GROUP_ID = process.env.GROUP_ID || 'report';
const PROCESS_DELAY_MS = Number(process.env.PROCESS_DELAY_MS ?? process.env.PROCESO_MS ?? 0);
const VERBOSE = process.env.VERBOSE !== 'false';

const dormir = (ms) => (ms > 0 ? new Promise((r) => setTimeout(r, ms)) : Promise.resolve());

function imprimirKpis() {
  const k = kpis.obtener();
  console.log('   ventas por hora:', Object.fromEntries(k.ventasPorHora.map((v) => [v.hora, v.total])),
    '| estados:', Object.fromEntries(k.pedidosPorEstado.map((e) => [e.estado, e.cantidad])),
    '| lead time:', `${k.leadTimePromedioSeg} s`,
    '| top:', k.topProductos.map((p) => `${p.productoId}x${p.unidades}`).join(', '));
}

async function procesar(evento) {
  // Falla simulada para mostrar reintentos + DLT (npm run producer -- --falla)
  if (evento.clienteId === 'CLI-FALLA') throw new Error('error simulado en report');

  await dormir(PROCESS_DELAY_MS);

  // 1) Un duplicado (mismo eventId) no es un error: se ignora ANTES de validar la transición.
  if (kpis.yaProcesado(evento.eventId)) {
    kpis.registrarDuplicado();
    if (VERBOSE) console.log(`   duplicado ignorado ${evento.eventId}`);
    return;
  }

  // 2) Regla del caso: no se puede despachar sin aceptar. Una re-entrega del último evento
  //    del pedido tampoco es una transición nueva (solo ocurre con IDEMPOTENCIA=off).
  const anterior = kpis.tipoActual(evento.pedidoId);
  const esReentrega = kpis.ultimoEventId(evento.pedidoId) === evento.eventId;
  if (!esReentrega && !transicionValida(anterior, evento.tipo)) {
    const e = new Error(`transicion invalida ${anterior ?? '(ninguno)'} -> ${evento.tipo}`);
    e.reintentable = false;   // error de negocio: reintentar no lo arregla -> DLT directo
    throw e;
  }

  kpis.aplicar(evento);
  if (VERBOSE) imprimirKpis();
}

if (require.main === module) {
  iniciarConsumidor({ clientId: `${GROUP_ID}-service`, groupId: GROUP_ID, procesar })
    .catch((e) => { console.error(e); process.exit(1); });
}

module.exports = { procesar, kpis };
