const test = require('node:test');
const assert = require('node:assert/strict');
process.env.VERBOSE = 'false';
const { procesar, tabla, registroTimeline, productor } = require('../audit/consumer');
const { crearEvento } = require('../shared/dto');

const enviados = [];
productor.send = async (m) => { enviados.push(m); };   // sin Kafka: se captura lo que se publicaría

const evento = crearEvento({
  eventId: 'A-1', tipo: 'PEDIDO_ACEPTADO', pedidoId: 'PED-T-1', clienteId: 'CLI-1', total: 1000,
  fecha: '2026-10-27T10:00:00.000Z', actor: { usuarioId: 'OPE-003', rol: 'OPERADOR' },
  estadoAnterior: 'CREADO', canal: 'APP',
});

test('el registro del timeline responde quién / qué / cuándo / desde dónde', () => {
  assert.deepEqual(registroTimeline(evento), {
    pedidoId: 'PED-T-1', quien: 'OPE-003 (OPERADOR)', que: 'PEDIDO_ACEPTADO',
    cuando: '2026-10-27T10:00:00.000Z', desdeDonde: 'APP', eventId: 'A-1',
  });
});

test('procesar guarda el evento y publica en audit.timeline con key = pedidoId', async () => {
  await procesar(evento, { headers: { correlationId: Buffer.from('corr-1') } });
  assert.equal(tabla.size, 1);
  assert.equal(enviados.length, 1);
  assert.equal(enviados[0].topic, 'audit.timeline');
  assert.equal(enviados[0].messages[0].key, 'PED-T-1');
  assert.equal(JSON.parse(enviados[0].messages[0].value).que, 'PEDIDO_ACEPTADO');
  assert.ok(enviados[0].messages[0].headers.correlationId);
});

test('un duplicado no repite la tabla ni el timeline (idempotencia)', async () => {
  await procesar(evento);
  assert.equal(tabla.size, 1);
  assert.equal(enviados.length, 1);
});

test('si publicar falla, el reintento SÍ publica y no duplica la tabla', async () => {
  const otro = crearEvento({ ...evento, eventId: 'A-2' });
  const original = productor.send;
  productor.send = async () => { throw new Error('broker caído'); };
  await assert.rejects(() => procesar(otro), /broker caído/);
  assert.equal(tabla.size, 2);                    // quedó guardado
  productor.send = original;
  await procesar(otro);                            // reintento
  assert.equal(tabla.size, 2);                     // sin duplicar
  assert.equal(enviados.length, 2);                // y ahora sí está en el timeline
});

test('audit no valida transiciones: un salto CREADO -> DESPACHADO se acepta (solo report lo rechaza)', async () => {
  const salto = crearEvento({ ...evento, eventId: 'A-3', tipo: 'PEDIDO_DESPACHADO', estadoNuevo: undefined, pedidoId: 'PED-T-2' });
  await procesar(salto);
  assert.equal(tabla.has('A-3'), true);
});
