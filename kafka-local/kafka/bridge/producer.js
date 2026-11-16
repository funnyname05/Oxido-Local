// Publicador de DEMOS y ERRORES. Simula a ms-pedidos360-orders (que en el proyecto final
// será quien publique); report y audit no cambian cuando se apague este mock.
//   npm run producer                  -> 10 eventos (3 pedidos avanzando por sus 5 estados)
//   npm run producer -- 20            -> 20 eventos
//   npm run producer -- 12 1500       -> 12 eventos, uno cada 1,5 s (para verlos en vivo)
//   npm run producer -- --malo        -> JSON roto + evento sin pedidoId (van a las dos DLT)
//   npm run producer -- --falla       -> evento válido que report no puede procesar (reintentos + DLT)
//   npm run producer -- --total-malo  -> PEDIDO_CREADO cuyo total no cuadra con los items
//   npm run producer -- --salto       -> un pedido que pasa de CREADO directo a DESPACHADO
//   npm run producer -- --duplicado   -> el mismo PEDIDO_CREADO dos veces (mismo eventId)
//
//   KEY_POR=eventId npm run producer -- 15   -> experimento de la key (rompe el orden por pedido)
//
// Cada ejecución usa un código de pedido nuevo (PED-XXXX-...), así repetir el comando no
// reinicia pedidos que ya avanzaron.
const crypto = require('crypto');
const { Partitioners } = require('kafkajs');
const { crearKafka } = require('../shared/kafka');
const { crearEvento, validar } = require('../shared/dto');
const { PEDIDOS } = require('../shared/topics');
const { FLUJO, crearRng, codigoRun, crearPedidoBase, actorDe, eventoDe } = require('./eventos');

const KEY_POR = process.env.KEY_POR || 'pedidoId';   // 'eventId' solo para el experimento de la Parte 2

const producer = crearKafka('bridge').producer({
  idempotent: true,        // sin duplicados por red
  maxInFlightRequests: 1,
  createPartitioner: Partitioners.DefaultPartitioner,
});

const claveDe = (evento) => (KEY_POR === 'eventId' ? evento.eventId : evento.pedidoId);
const dormir = (ms) => new Promise((r) => setTimeout(r, ms));

// Valida el evento y lo publica como lo haría el servicio real
async function publicar(evento, correlationId) {
  const errores = validar(evento);
  if (errores.length) throw new Error(errores.join());
  const [r] = await producer.send({
    topic: PEDIDOS,
    acks: -1,                // all
    messages: [{
      key: claveDe(evento),  // mismo pedido, misma particion
      value: JSON.stringify(evento),
      headers: { correlationId },
    }],
  });
  console.log(`-> p${r.partition} off${r.baseOffset}  ${evento.pedidoId}  ${evento.tipo}`);
}

// Envía tal cual, sin validar: solo para provocar errores en los consumidores
async function publicarCrudo(key, value) {
  await producer.send({
    topic: PEDIDOS,
    acks: -1,
    messages: [{ key, value, headers: { correlationId: crypto.randomUUID() } }],
  });
  console.log(`-> (crudo) ${value.slice(0, 90)}${value.length > 90 ? '...' : ''}`);
}

// Plan de n eventos: varios pedidos "en vuelo" avanzando por CREADO -> ... -> ENTREGADO.
// Con n >= 45 hay 9 o más pedidoId distintos (para repartir bien entre las 3 particiones).
function planDemo(n, rng, codigo) {
  const enVuelo = Math.max(3, Math.min(9, Math.ceil(n / 5)));
  let contador = 0;
  const nuevo = () => ({ base: crearPedidoBase(rng, ++contador, codigo), pendientes: [...FLUJO], anterior: null });
  const activos = Array.from({ length: enVuelo }, nuevo);
  const plan = [];
  while (plan.length < n) {
    for (let i = 0; i < activos.length && plan.length < n; i++) {
      const p = activos[i];
      const tipo = p.pendientes.shift();
      plan.push({ base: p.base, tipo, anterior: p.anterior });
      p.anterior = tipo;
      if (p.pendientes.length === 0) activos[i] = nuevo();   // cuando uno termina entra otro
    }
  }
  return plan;
}

async function main() {
  const args = process.argv.slice(2);
  const banderas = args.filter((a) => a.startsWith('--'));
  const numeros = args.filter((a) => !a.startsWith('--')).map(Number);
  const rng = crearRng();
  const codigo = codigoRun(rng);

  await producer.connect();

  if (banderas.length === 0) {
    const n = numeros[0] || 10;
    const pausa = numeros[1] || 0;   // ms entre eventos
    for (const { base, tipo, anterior } of planDemo(n, rng, codigo)) {
      const evento = eventoDe(base, tipo, anterior, actorDe(rng, base, tipo, anterior));
      await publicar(evento, base.correlationId);
      if (pausa) await dormir(pausa);
    }
  }

  for (const bandera of banderas) {
    if (bandera === '--malo') {
      await publicarCrudo('P-ROTO', '{ esto no es JSON');
      const base = crearPedidoBase(rng, 1, codigo);
      const sinId = crearEvento({ tipo: 'PEDIDO_CREADO', clienteId: base.clienteId, total: base.total,
        actor: { usuarioId: base.clienteId, rol: 'CLIENTE' }, items: base.items, canal: base.canal });
      await publicarCrudo('SIN-ID', JSON.stringify(sinId));

    } else if (bandera === '--falla') {
      const base = { ...crearPedidoBase(rng, 9999, codigo), clienteId: 'CLI-FALLA' };
      await publicar(eventoDe(base, 'PEDIDO_CREADO', null, { usuarioId: 'CLI-FALLA', rol: 'CLIENTE' }), base.correlationId);

    } else if (bandera === '--total-malo') {
      const base = crearPedidoBase(rng, 1001, codigo);
      const evento = eventoDe(base, 'PEDIDO_CREADO', null, { usuarioId: base.clienteId, rol: 'CLIENTE' });
      evento.total += 1000;   // ya no es la suma de cantidad x precioUnitario
      await publicarCrudo(evento.pedidoId, JSON.stringify(evento));

    } else if (bandera === '--salto') {
      const base = crearPedidoBase(rng, 2001, codigo);
      await publicar(eventoDe(base, 'PEDIDO_CREADO', null, { usuarioId: base.clienteId, rol: 'CLIENTE' }), base.correlationId);
      // CREADO -> DESPACHADO: cada evento es válido, pero la transición no
      await publicar(eventoDe(base, 'PEDIDO_DESPACHADO', 'PEDIDO_CREADO', actorDe(rng, base, 'PEDIDO_DESPACHADO', 'PEDIDO_CREADO')), base.correlationId);

    } else if (bandera === '--duplicado') {
      const base = crearPedidoBase(rng, 3001, codigo);
      const evento = eventoDe(base, 'PEDIDO_CREADO', null, { usuarioId: base.clienteId, rol: 'CLIENTE' });
      await publicar(evento, base.correlationId);
      await publicar(evento, base.correlationId);   // reintento por corte de red: MISMO eventId

    } else {
      console.error(`Opcion desconocida: ${bandera}`);
    }
  }

  await producer.disconnect();
}

main().catch((e) => { console.error(e.message); process.exit(1); });
