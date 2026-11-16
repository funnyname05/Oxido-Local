const test = require('node:test');
const assert = require('node:assert/strict');
const { validar, crearEvento, estadoDe } = require('../shared/dto');

const items = [
  { productoId: 'PRD-001', nombre: 'AK47 | Chatarra Forjada', categoria: 'ARMAS', cantidad: 2, precioUnitario: 4200 },
  { productoId: 'PRD-006', nombre: 'Casco Minero Reforzado', categoria: 'ROPA', cantidad: 1, precioUnitario: 990 },
];

const base = (extra = {}) => crearEvento({
  tipo: 'PEDIDO_CREADO',
  pedidoId: 'PED-TEST-000001',
  clienteId: 'CLI-0001',
  total: 9390,
  actor: { usuarioId: 'CLI-0001', rol: 'CLIENTE' },
  items,
  canal: 'APP',
  comuna: 'Providencia',
  sucursalId: 'SUC-01',
  ...extra,
});

test('un evento v2 correcto no tiene errores', () => {
  assert.deepEqual(validar(base()), []);
});

test('crearEvento deja version 2, estadoNuevo y estadoAnterior null en PEDIDO_CREADO', () => {
  const e = base();
  assert.equal(e.version, 2);
  assert.equal(e.estadoNuevo, 'CREADO');
  assert.equal(e.estadoAnterior, null);
  assert.equal(estadoDe('PEDIDO_EN_PREPARACION'), 'EN_PREPARACION');
});

test('el evento serializado conserva los campos del contrato', () => {
  const json = JSON.parse(JSON.stringify(base()));
  for (const campo of ['eventId', 'tipo', 'version', 'fecha', 'pedidoId', 'clienteId', 'total', 'actor',
    'estadoAnterior', 'estadoNuevo', 'items', 'canal', 'comuna', 'sucursalId']) {
    assert.ok(campo in json, `falta ${campo}`);
  }
});

test('total que no cuadra con los items se rechaza', () => {
  const errores = validar(base({ total: 10390 }));
  assert.ok(errores.some((m) => m.includes('no cuadra con items')), errores.join());
});

test('PEDIDO_CREADO sin items o con items vacíos se rechaza', () => {
  assert.ok(validar(base({ items: undefined })).some((m) => m.includes('items requerido')));
  assert.ok(validar(base({ items: [] })).some((m) => m.includes('items requerido')));
});

test('cantidad <= 0 se rechaza', () => {
  const malos = [{ ...items[0], cantidad: 0 }];
  assert.ok(validar(base({ items: malos, total: 0 })).some((m) => m.includes('cantidad debe ser > 0')));
});

test('tipo desconocido, version distinta y sin pedidoId se rechazan', () => {
  assert.ok(validar(base({ tipo: 'PEDIDO_RARO' })).some((m) => m.includes('tipo')));
  assert.ok(validar({ ...base(), version: 1 }).some((m) => m.includes('version')));
  assert.ok(validar(base({ pedidoId: undefined })).some((m) => m.includes('pedidoId')));
});

test('actor obligatorio y con rol valido', () => {
  assert.ok(validar(base({ actor: undefined })).some((m) => m.includes('actor')));
  assert.ok(validar(base({ actor: { usuarioId: 'x', rol: 'HACKER' } })).some((m) => m.includes('actor')));
});

test('estadoNuevo debe coincidir con el tipo y estadoAnterior con el tipo de evento', () => {
  assert.ok(validar({ ...base(), estadoNuevo: 'ACEPTADO' }).some((m) => m.includes('estadoNuevo')));
  assert.ok(validar({ ...base(), estadoAnterior: 'CREADO' }).some((m) => m.includes('estadoAnterior')));
  const aceptado = crearEvento({ ...base(), tipo: 'PEDIDO_ACEPTADO', estadoNuevo: undefined, estadoAnterior: null,
    actor: { usuarioId: 'OPE-001', rol: 'OPERADOR' } });
  assert.ok(validar(aceptado).some((m) => m.includes('estadoAnterior')));
});

test('los eventos posteriores a CREADO no exigen items', () => {
  const e = crearEvento({ tipo: 'PEDIDO_ACEPTADO', estadoAnterior: 'CREADO', pedidoId: 'P', clienteId: 'C',
    total: 100, actor: { usuarioId: 'OPE-001', rol: 'OPERADOR' }, canal: 'WEB' });
  assert.deepEqual(validar(e), []);
});

test('cosas que no son un objeto se rechazan', () => {
  assert.deepEqual(validar(null), ['el evento no es un objeto']);
  assert.deepEqual(validar('hola'), ['el evento no es un objeto']);
  assert.deepEqual(validar([]), ['el evento no es un objeto']);
});
