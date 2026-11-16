// Generación de eventos simulados (lógica pura, sin Kafka): la comparten
// bridge/generar.js (volumen) y bridge/producer.js (demos y errores).
// Simula el mensaje EXACTAMENTE como lo publicará el servicio real de pedidos:
// mismos campos y tipos, misma key (pedidoId) y mismo header (correlationId).
const crypto = require('crypto');
const { crearEvento, estadoDe } = require('../shared/dto');

// Catálogo de prueba (en el proyecto final los productos vienen de catalog).
const CATALOGO = [
  { productoId: 'PRD-001', nombre: 'AK47 | Chatarra Forjada', categoria: 'ARMAS', precioUnitario: 4200 },
  { productoId: 'PRD-002', nombre: 'MP5A4 | Protocolo Nocturno', categoria: 'ARMAS', precioUnitario: 3100 },
  { productoId: 'PRD-003', nombre: 'Bolt Action | Francotirador Óxido', categoria: 'ARMAS', precioUnitario: 5400 },
  { productoId: 'PRD-004', nombre: 'Campera Chatarrero del Desierto', categoria: 'ROPA', precioUnitario: 1800 },
  { productoId: 'PRD-005', nombre: 'Máscara Cráneo de Zorro', categoria: 'ROPA', precioUnitario: 1350 },
  { productoId: 'PRD-006', nombre: 'Casco Minero Reforzado', categoria: 'ROPA', precioUnitario: 990 },
  { productoId: 'PRD-007', nombre: 'Pico Óxido Radioactivo', categoria: 'HERRAMIENTAS', precioUnitario: 950 },
  { productoId: 'PRD-008', nombre: 'Puerta Blindada Bunker', categoria: 'HERRAMIENTAS', precioUnitario: 2600 },
  { productoId: 'PRD-009', nombre: 'Hacha Filo de Guerra', categoria: 'HERRAMIENTAS', precioUnitario: 1200 },
];

const COMUNAS = ['Providencia', 'Ñuñoa', 'Las Condes', 'Santiago', 'Maipú', 'La Florida', 'Macul', 'Peñalolén'];
const SUCURSALES = ['SUC-01', 'SUC-02', 'SUC-03'];

const FLUJO = [
  'PEDIDO_CREADO',
  'PEDIDO_ACEPTADO',
  'PEDIDO_EN_PREPARACION',
  'PEDIDO_DESPACHADO',
  'PEDIDO_ENTREGADO',
];

// Minutos que pasan ANTES de cada estado (rango [min, max]); solo se usa en generar.js
const ESPERA_MIN = {
  PEDIDO_ACEPTADO: [1, 5],
  PEDIDO_EN_PREPARACION: [3, 15],
  PEDIDO_DESPACHADO: [5, 20],
  PEDIDO_ENTREGADO: [10, 45],
  PEDIDO_CANCELADO: [1, 10],
};

// ---------- Aleatorio con semilla (reproducible) ----------
function crearRng(semilla = Date.now()) {
  let a = semilla >>> 0;
  return () => {
    a = (a + 0x6D2B79F5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
const entero = (rng, min, max) => min + Math.floor(rng() * (max - min + 1));
const elegir = (rng, lista) => lista[Math.floor(rng() * lista.length)];

function codigoRun(rng) {
  return Array.from({ length: 4 }, () => String.fromCharCode(65 + Math.floor(rng() * 26))).join('');
}

// ---------- Un pedido: datos fijos que comparten todos sus eventos ----------
function crearPedidoBase(rng, secuencia, codigo) {
  const cantidadItems = entero(rng, 1, 3);
  const elegidos = new Set();
  while (elegidos.size < cantidadItems) elegidos.add(entero(rng, 0, CATALOGO.length - 1));
  const items = [...elegidos].map((i) => ({ ...CATALOGO[i], cantidad: entero(rng, 1, 3) }));
  const clienteId = `CLI-${String(entero(rng, 1, 400)).padStart(4, '0')}`;

  return {
    pedidoId: `PED-${codigo}-${String(secuencia).padStart(6, '0')}`,
    clienteId,
    items,
    total: items.reduce((s, it) => s + it.cantidad * it.precioUnitario, 0),
    canal: rng() < 0.6 ? 'APP' : 'WEB',
    comuna: elegir(rng, COMUNAS),
    sucursalId: elegir(rng, SUCURSALES),
    correlationId: crypto.randomUUID(),   // viaja en el header; une todos los eventos del pedido
  };
}

// Quién ejecuta cada cambio: el CLIENTE crea; el OPERADOR acepta, prepara y despacha.
function actorDe(rng, base, tipo, tipoAnterior) {
  if (tipo === 'PEDIDO_CREADO') return { usuarioId: base.clienteId, rol: 'CLIENTE' };
  if (tipo === 'PEDIDO_CANCELADO' && tipoAnterior === 'PEDIDO_CREADO') {
    return { usuarioId: base.clienteId, rol: 'CLIENTE' };
  }
  if (tipo === 'PEDIDO_CANCELADO' && rng() < 0.2) return { usuarioId: 'ADM-001', rol: 'ADMIN' };
  return { usuarioId: `OPE-${String(entero(rng, 1, 5)).padStart(3, '0')}`, rol: 'OPERADOR' };
}

// Construye un evento v2 a partir del pedido base.
function eventoDe(base, tipo, tipoAnterior, actor, fecha) {
  return crearEvento({
    tipo,
    fecha,
    pedidoId: base.pedidoId,
    clienteId: base.clienteId,
    total: base.total,
    actor,
    estadoAnterior: tipoAnterior ? estadoDe(tipoAnterior) : null,
    items: base.items,
    canal: base.canal,
    comuna: base.comuna,
    sucursalId: base.sucursalId,
  });
}

// Secuencia de tipos de un pedido: ciclo completo o cancelado antes de despacharse.
function secuenciaDe(rng, probCancelar) {
  if (rng() >= probCancelar) return FLUJO;
  const corte = entero(rng, 1, 3);                       // cancela tras CREADO, ACEPTADO o EN_PREPARACION
  return [...FLUJO.slice(0, corte), 'PEDIDO_CANCELADO'];
}

// Eventos de un pedido con fechas simuladas a partir de `inicio` (Date).
function eventosDePedido(rng, base, inicio, probCancelar) {
  const tipos = secuenciaDe(rng, probCancelar);
  const eventos = [];
  let t = inicio.getTime();
  tipos.forEach((tipo, i) => {
    if (i > 0) {
      const [min, max] = ESPERA_MIN[tipo];
      t += entero(rng, min * 60, max * 60) * 1000;       // espera en segundos
    }
    const anterior = i > 0 ? tipos[i - 1] : null;
    const actor = actorDe(rng, base, tipo, anterior);
    eventos.push({
      evento: eventoDe(base, tipo, anterior, actor, new Date(t).toISOString()),
      correlationId: base.correlationId,
    });
  });
  return eventos;
}

// Genera `eventos` eventos (o `pedidos` pedidos) en ORDEN CRONOLÓGICO.
// Cada elemento: { evento, correlationId }. El orden por pedido siempre es válido.
// Los pedidos más recientes quedan "en curso": solo se incluyen los eventos que ya
// ocurrieron a la hora `ahora`, así el panel de estados activos tiene datos reales.
function generarEventos({
  eventos = 5000,
  pedidos,
  ahora = new Date(),
  ventanaHoras = 24,
  probCancelar = 0.08,
  semilla = Date.now(),
  codigo,
} = {}) {
  if (!(ventanaHoras > 0)) throw new Error('ventanaHoras debe ser mayor que 0');
  const rng = crearRng(semilla);
  const cod = codigo || codigoRun(rng);
  const ventanaMs = ventanaHoras * 3600 * 1000;
  const limite = ahora.toISOString();

  const lista = [];
  let n = 0;
  while (pedidos ? n < pedidos : lista.length < eventos) {
    n++;
    const base = crearPedidoBase(rng, n, cod);
    const inicio = new Date(ahora.getTime() - rng() * ventanaMs);   // el pedido nace dentro de la ventana
    // los eventos que caerían en el futuro todavía no ocurrieron: el pedido sigue en curso
    lista.push(...eventosDePedido(rng, base, inicio, probCancelar).filter((x) => x.evento.fecha <= limite));
  }

  // Orden cronológico (estable): los eventos de un mismo pedido nunca se desordenan.
  lista.sort((a, b) => (a.evento.fecha < b.evento.fecha ? -1 : a.evento.fecha > b.evento.fecha ? 1 : 0));
  return pedidos ? lista : lista.slice(0, eventos);
}

module.exports = {
  CATALOGO, FLUJO, crearRng, entero, elegir, codigoRun,
  crearPedidoBase, actorDe, eventoDe, generarEventos,
};
