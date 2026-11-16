// Flujo completo de report.procesar: duplicados, transiciones y errores no reintentables.
const test = require('node:test');
const assert = require('node:assert/strict');
process.env.VERBOSE = 'false';
const { procesar, kpis } = require('../report/consumer');
const { crearEvento } = require('../shared/dto');

let seq = 1000;
const ev = (tipo, pedidoId, extra = {}) => crearEvento({
  eventId: `R-${++seq}`, tipo, pedidoId, clienteId: 'CLI-1', total: 1000, canal: 'WEB',
  actor: { usuarioId: 'OPE-001', rol: 'OPERADOR' }, estadoAnterior: tipo === 'PEDIDO_CREADO' ? null : 'CREADO',
  items: [{ productoId: 'PRD-1', nombre: 'x', categoria: 'X', cantidad: 1, precioUnitario: 1000 }], ...extra,
});

test('un flujo válido actualiza los KPIs', async () => {
  for (const tipo of ['PEDIDO_CREADO', 'PEDIDO_ACEPTADO', 'PEDIDO_EN_PREPARACION', 'PEDIDO_DESPACHADO']) {
    await procesar(ev(tipo, 'OK-1'));
  }
  assert.equal(kpis.tipoActual('OK-1'), 'PEDIDO_DESPACHADO');
});

test('CREADO -> DESPACHADO lanza un error NO reintentable con el motivo', async () => {
  await procesar(ev('PEDIDO_CREADO', 'SALTO-1'));
  await assert.rejects(
    () => procesar(ev('PEDIDO_DESPACHADO', 'SALTO-1')),
    (e) => e.reintentable === false && e.message === 'transicion invalida PEDIDO_CREADO -> PEDIDO_DESPACHADO',
  );
  assert.equal(kpis.tipoActual('SALTO-1'), 'PEDIDO_CREADO');   // el estado no se movió
});

test('un evento que no es PEDIDO_CREADO sobre un pedido desconocido es inválido', async () => {
  await assert.rejects(
    () => procesar(ev('PEDIDO_ACEPTADO', 'FANTASMA')),
    (e) => e.reintentable === false && e.message.includes('(ninguno) -> PEDIDO_ACEPTADO'),
  );
});

test('un duplicado se ignora SIN tratarlo como transición inválida', async () => {
  const creado = ev('PEDIDO_CREADO', 'DUP-1');
  await procesar(creado);
  await procesar(ev('PEDIDO_ACEPTADO', 'DUP-1'));
  await procesar(creado);                          // reentrega tardía del CREADO
  assert.equal(kpis.tipoActual('DUP-1'), 'PEDIDO_ACEPTADO');
  assert.ok(kpis.obtener().duplicadosIgnorados >= 1);
});

test('CLI-FALLA lanza un error reintentable (reintentos + DLT)', async () => {
  await assert.rejects(
    () => procesar(ev('PEDIDO_CREADO', 'FALLA-1', { clienteId: 'CLI-FALLA' })),
    (e) => e.reintentable !== false && e.message.includes('error simulado'),
  );
});
