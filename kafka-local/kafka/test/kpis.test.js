const test = require('node:test');
const assert = require('node:assert/strict');
const { crearKpis } = require('../report/kpis');
const { crearEvento } = require('../shared/dto');

const ITEM = (productoId, cantidad, precioUnitario) => ({ productoId, nombre: productoId, categoria: 'X', cantidad, precioUnitario });
let seq = 0;
const ev = (tipo, pedidoId, fecha, extra = {}) => crearEvento({
  eventId: `E-${++seq}`, tipo, fecha, pedidoId, clienteId: 'CLI-1', total: 1000,
  actor: { usuarioId: 'OPE-001', rol: 'OPERADOR' }, canal: 'WEB',
  items: [ITEM('PRD-1', 1, 1000)], ...extra,
});

test('ventasPorHora suma por hora y resta los cancelados en la hora en que se vendieron', () => {
  const k = crearKpis();
  k.aplicar(ev('PEDIDO_CREADO', 'A', '2026-10-27T16:05:00.000Z', { total: 3000, items: [ITEM('PRD-1', 3, 1000)] }));
  k.aplicar(ev('PEDIDO_CREADO', 'B', '2026-10-27T16:50:00.000Z', { total: 2000, items: [ITEM('PRD-1', 2, 1000)] }));
  k.aplicar(ev('PEDIDO_CREADO', 'C', '2026-10-27T17:10:00.000Z'));
  assert.deepEqual(k.obtener().ventasPorHora, [
    { hora: '2026-10-27T16', total: 5000 },
    { hora: '2026-10-27T17', total: 1000 },
  ]);
  // se cancela B mucho después: se resta de las 16h, no de la hora de la cancelación
  k.aplicar(ev('PEDIDO_CANCELADO', 'B', '2026-10-27T20:00:00.000Z', { total: 2000 }));
  assert.deepEqual(k.obtener().ventasPorHora[0], { hora: '2026-10-27T16', total: 3000 });
});

test('leadTime: promedio de (ENTREGADO - CREADO) solo de pedidos entregados', () => {
  const k = crearKpis();
  k.aplicar(ev('PEDIDO_CREADO', 'A', '2026-10-27T10:00:00.000Z'));
  k.aplicar(ev('PEDIDO_ENTREGADO', 'A', '2026-10-27T10:30:00.000Z'));   // 1800 s
  k.aplicar(ev('PEDIDO_CREADO', 'B', '2026-10-27T11:00:00.000Z'));
  k.aplicar(ev('PEDIDO_ENTREGADO', 'B', '2026-10-27T11:10:00.000Z'));   // 600 s
  k.aplicar(ev('PEDIDO_CREADO', 'C', '2026-10-27T12:00:00.000Z'));      // no entregado: no cuenta
  const { leadTimePromedioSeg, leadTime } = k.obtener();
  assert.equal(leadTimePromedioSeg, 1200);
  assert.equal(leadTime.promedioSeg, 1200);
  assert.deepEqual(leadTime.pedidos.map((p) => [p.pedidoId, p.segundos]), [['A', 1800], ['B', 600]]);
});

test('pedidosPorEstado cuenta el ÚLTIMO estado de los pedidos activos (sin ENTREGADO ni CANCELADO)', () => {
  const k = crearKpis();
  const t = '2026-10-27T10:00:00.000Z';
  k.aplicar(ev('PEDIDO_CREADO', 'A', t));
  k.aplicar(ev('PEDIDO_ACEPTADO', 'A', t));
  k.aplicar(ev('PEDIDO_CREADO', 'B', t));
  k.aplicar(ev('PEDIDO_CREADO', 'C', t));
  k.aplicar(ev('PEDIDO_CANCELADO', 'C', t));
  k.aplicar(ev('PEDIDO_CREADO', 'D', t));
  k.aplicar(ev('PEDIDO_ENTREGADO', 'D', t));
  const porEstado = Object.fromEntries(k.obtener().pedidosPorEstado.map((e) => [e.estado, e.cantidad]));
  assert.deepEqual(porEstado, { ACEPTADO: 1, CREADO: 1 });
});

test('topProductos: los 3 con más unidades vendidas', () => {
  const k = crearKpis();
  const t = '2026-10-27T10:00:00.000Z';
  const pedido = (id, items) => k.aplicar(ev('PEDIDO_CREADO', id, t, {
    items, total: items.reduce((s, i) => s + i.cantidad * i.precioUnitario, 0) }));
  pedido('A', [ITEM('PRD-1', 5, 100), ITEM('PRD-2', 1, 100)]);
  pedido('B', [ITEM('PRD-2', 3, 100), ITEM('PRD-3', 2, 100)]);
  pedido('C', [ITEM('PRD-4', 1, 100), ITEM('PRD-3', 1, 100)]);
  assert.deepEqual(k.obtener().topProductos, [
    { productoId: 'PRD-1', unidades: 5 },
    { productoId: 'PRD-2', unidades: 4 },
    { productoId: 'PRD-3', unidades: 3 },
  ]);
});

test('idempotencia: el mismo eventId se cuenta una sola vez', () => {
  const k = crearKpis({ idempotencia: true });
  const e = ev('PEDIDO_CREADO', 'A', '2026-10-27T10:00:00.000Z', { total: 1000 });
  assert.equal(k.aplicar(e), true);
  assert.equal(k.aplicar(e), false);
  assert.equal(k.yaProcesado(e.eventId), true);
  const r = k.obtener();
  assert.equal(r.ventasPorHora[0].total, 1000);
  assert.equal(r.topProductos[0].unidades, 1);
  assert.equal(r.duplicadosIgnorados, 1);
});

test('sin idempotencia el duplicado se cuenta dos veces (el experimento de la Parte 3)', () => {
  const k = crearKpis({ idempotencia: false });
  const e = ev('PEDIDO_CREADO', 'A', '2026-10-27T10:00:00.000Z', { total: 1000 });
  k.aplicar(e);
  k.aplicar(e);
  const r = k.obtener();
  assert.equal(r.ventasPorHora[0].total, 2000);
  assert.equal(r.topProductos[0].unidades, 2);
  assert.equal(k.yaProcesado(e.eventId), false);
});

test('tipoActual y ultimoEventId siguen al pedido', () => {
  const k = crearKpis();
  assert.equal(k.tipoActual('A'), null);
  const e = ev('PEDIDO_CREADO', 'A', '2026-10-27T10:00:00.000Z');
  k.aplicar(e);
  assert.equal(k.tipoActual('A'), 'PEDIDO_CREADO');
  assert.equal(k.ultimoEventId('A'), e.eventId);
});
