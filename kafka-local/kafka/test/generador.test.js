const test = require('node:test');
const assert = require('node:assert/strict');
const { generarEventos } = require('../bridge/eventos');
const { validar } = require('../shared/dto');
const { transicionValida } = require('../shared/estados');

const AHORA = new Date('2026-11-11T18:00:00.000Z');
const generar = (opts = {}) => generarEventos({ ahora: AHORA, semilla: 42, ...opts });

test('genera exactamente 5.000 eventos y todos cumplen el contrato v2', () => {
  const lista = generar({ eventos: 5000 });
  assert.equal(lista.length, 5000);
  for (const { evento } of lista) assert.deepEqual(validar(evento), [], evento.eventId);
});

test('cada pedido respeta la regla de transiciones en el orden de publicación', () => {
  const ultimo = new Map();
  for (const { evento } of generar({ eventos: 5000 })) {
    const anterior = ultimo.get(evento.pedidoId) ?? null;
    assert.ok(transicionValida(anterior, evento.tipo), `${evento.pedidoId}: ${anterior} -> ${evento.tipo}`);
    ultimo.set(evento.pedidoId, evento.tipo);
  }
});

test('los eventos salen en orden cronológico y ninguno cae en el futuro', () => {
  const fechas = generar({ eventos: 5000 }).map(({ evento }) => evento.fecha);
  for (let i = 1; i < fechas.length; i++) assert.ok(fechas[i - 1] <= fechas[i]);
  assert.ok(fechas.at(-1) <= AHORA.toISOString());
});

test('el estadoAnterior de cada evento es el estado del evento previo del pedido', () => {
  const ultimo = new Map();
  for (const { evento } of generar({ eventos: 2000 })) {
    const prev = ultimo.get(evento.pedidoId);
    assert.equal(evento.estadoAnterior, prev ?? null);
    ultimo.set(evento.pedidoId, evento.estadoNuevo);
  }
});

test('quién actúa: el CLIENTE crea y el OPERADOR despacha', () => {
  for (const { evento } of generar({ eventos: 2000 })) {
    if (evento.tipo === 'PEDIDO_CREADO') {
      assert.deepEqual(evento.actor, { usuarioId: evento.clienteId, rol: 'CLIENTE' });
    }
    if (['PEDIDO_ACEPTADO', 'PEDIDO_EN_PREPARACION', 'PEDIDO_DESPACHADO', 'PEDIDO_ENTREGADO'].includes(evento.tipo)) {
      assert.equal(evento.actor.rol, 'OPERADOR');
    }
  }
});

test('hay variedad: unos mil pedidos, algunos cancelados, y el pedidoId tiene el formato PED-XXXX-NNNNNN', () => {
  const lista = generar({ eventos: 5000 });
  const pedidos = new Set(lista.map(({ evento }) => evento.pedidoId));
  assert.ok(pedidos.size > 900 && pedidos.size < 1300, `pedidos: ${pedidos.size}`);
  assert.ok(lista.some(({ evento }) => evento.tipo === 'PEDIDO_CANCELADO'));
  assert.ok(lista.some(({ evento }) => evento.tipo === 'PEDIDO_ENTREGADO'));
  for (const id of pedidos) assert.match(id, /^PED-[A-Z]{4}-\d{6}$/);
});

test('--pedidos=N genera N pedidos; los terminados acaban en ENTREGADO o CANCELADO y los recientes quedan en curso', () => {
  const lista = generar({ pedidos: 200 });
  const porPedido = new Map();
  for (const { evento } of lista) porPedido.set(evento.pedidoId, [...(porPedido.get(evento.pedidoId) ?? []), evento.tipo]);
  assert.equal(porPedido.size, 200);
  const enCurso = [...porPedido.values()].filter((t) => !['PEDIDO_ENTREGADO', 'PEDIDO_CANCELADO'].includes(t.at(-1)));
  assert.ok(enCurso.length > 0, 'debe haber pedidos en curso');
  assert.ok(enCurso.length < 200, 'y también pedidos terminados');
  for (const tipos of porPedido.values()) assert.equal(tipos[0], 'PEDIDO_CREADO');
});

test('hay pedidos activos repartidos en varios estados (para el panel de estados)', () => {
  const ultimo = new Map();
  for (const { evento } of generar({ eventos: 5000 })) ultimo.set(evento.pedidoId, evento.tipo);
  const activos = new Set([...ultimo.values()].filter((t) => !['PEDIDO_ENTREGADO', 'PEDIDO_CANCELADO'].includes(t)));
  assert.ok(activos.size >= 3, `estados activos: ${[...activos].join()}`);
});

test('los eventos de un pedido comparten correlationId y llevan items, canal, comuna y sucursal', () => {
  const lista = generar({ eventos: 300 });
  const corr = new Map();
  for (const { evento, correlationId } of lista) {
    assert.ok(correlationId);
    assert.equal(corr.get(evento.pedidoId) ?? correlationId, correlationId);
    corr.set(evento.pedidoId, correlationId);
    assert.ok(evento.items.length >= 1 && evento.comuna && evento.sucursalId && ['APP', 'WEB'].includes(evento.canal));
  }
});

test('con la misma semilla y la misma hora salen los mismos datos de negocio', () => {
  const sinIds = (l) => l.map(({ evento: e }) => ({ ...e, eventId: undefined }));
  assert.deepEqual(sinIds(generar({ eventos: 200, codigo: 'ABCD' })), sinIds(generar({ eventos: 200, codigo: 'ABCD' })));
});

test('una ventana invalida (0 o negativa) se rechaza', () => {
  assert.throws(() => generar({ ventanaHoras: 0 }), /ventanaHoras/);
  assert.throws(() => generar({ ventanaHoras: -3 }), /ventanaHoras/);
});
