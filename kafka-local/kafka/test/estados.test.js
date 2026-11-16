const test = require('node:test');
const assert = require('node:assert/strict');
const { transicionValida, TRANSICIONES } = require('../shared/estados');

test('el flujo normal es válido de punta a punta', () => {
  const flujo = [null, 'PEDIDO_CREADO', 'PEDIDO_ACEPTADO', 'PEDIDO_EN_PREPARACION', 'PEDIDO_DESPACHADO', 'PEDIDO_ENTREGADO'];
  for (let i = 1; i < flujo.length; i++) assert.ok(transicionValida(flujo[i - 1], flujo[i]), `${flujo[i - 1]} -> ${flujo[i]}`);
});

test('no se puede despachar sin aceptar', () => {
  assert.equal(transicionValida('PEDIDO_CREADO', 'PEDIDO_DESPACHADO'), false);
  assert.equal(transicionValida('PEDIDO_ACEPTADO', 'PEDIDO_DESPACHADO'), false);
});

test('el primer evento de un pedido solo puede ser PEDIDO_CREADO', () => {
  assert.ok(transicionValida(null, 'PEDIDO_CREADO'));
  assert.ok(transicionValida(undefined, 'PEDIDO_CREADO'));
  assert.equal(transicionValida(null, 'PEDIDO_ACEPTADO'), false);
});

test('se puede cancelar hasta EN_PREPARACION, no después', () => {
  for (const desde of ['PEDIDO_CREADO', 'PEDIDO_ACEPTADO', 'PEDIDO_EN_PREPARACION']) {
    assert.ok(transicionValida(desde, 'PEDIDO_CANCELADO'), desde);
  }
  assert.equal(transicionValida('PEDIDO_DESPACHADO', 'PEDIDO_CANCELADO'), false);
});

test('ENTREGADO y CANCELADO son estados finales', () => {
  assert.deepEqual(TRANSICIONES.PEDIDO_ENTREGADO, []);
  assert.deepEqual(TRANSICIONES.PEDIDO_CANCELADO, []);
  assert.equal(transicionValida('PEDIDO_ENTREGADO', 'PEDIDO_CANCELADO'), false);
});

test('repetir el mismo estado o retroceder es inválido', () => {
  assert.equal(transicionValida('PEDIDO_CREADO', 'PEDIDO_CREADO'), false);
  assert.equal(transicionValida('PEDIDO_ACEPTADO', 'PEDIDO_CREADO'), false);
});

test('un estado desconocido no rompe (como "constructor")', () => {
  assert.equal(transicionValida('constructor', 'PEDIDO_CREADO'), false);
  assert.equal(transicionValida('__proto__', 'PEDIDO_CREADO'), false);
});
