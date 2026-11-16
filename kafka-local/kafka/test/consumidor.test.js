// Prueba la infraestructura del consumidor con un Kafka falso (sin broker):
// validación, errores no reintentables, reintentos y DLT por consumidor.
process.env.BACKOFF_MS = '1';      // reintentos rápidos en la prueba
process.env.VERBOSE = 'false';
const test = require('node:test');
const assert = require('node:assert/strict');
const { iniciarConsumidor } = require('../shared/consumidor');
const { crearEvento } = require('../shared/dto');

function kafkaFalso() {
  const dlt = [];
  let eachMessage;
  const kafka = {
    consumer: () => ({
      events: { GROUP_JOIN: 'consumer.group_join' },
      on() {}, connect: async () => {}, subscribe: async () => {}, disconnect: async () => {},
      run: async ({ eachMessage: f }) => { eachMessage = f; },
    }),
    producer: () => ({ connect: async () => {}, disconnect: async () => {}, send: async (m) => { dlt.push(m); } }),
  };
  const entregar = (valor, { key = 'PED-1', offset = '7', partition = 1 } = {}) =>
    eachMessage({ message: { key: Buffer.from(key), value: valor === null ? null : Buffer.from(valor), headers: {}, offset }, partition });
  return { kafka, dlt, entregar };
}

const valido = (extra = {}) => JSON.stringify(crearEvento({
  tipo: 'PEDIDO_CREADO', pedidoId: 'PED-1', clienteId: 'CLI-1', total: 1000, canal: 'WEB',
  actor: { usuarioId: 'CLI-1', rol: 'CLIENTE' },
  items: [{ productoId: 'PRD-1', nombre: 'x', categoria: 'X', cantidad: 1, precioUnitario: 1000 }], ...extra,
}));
const header = (msg, nombre) => msg.headers[nombre];

test('un evento válido llega a procesar() con su contexto y no va a la DLT', async () => {
  const f = kafkaFalso();
  const vistos = [];
  await iniciarConsumidor({ clientId: 'c', groupId: 'report', kafka: f.kafka, senales: false,
    procesar: async (e, ctx) => { vistos.push([e.pedidoId, ctx.partition, ctx.offset]); } });
  await f.entregar(valido());
  assert.deepEqual(vistos, [['PED-1', 1, '7']]);
  assert.equal(f.dlt.length, 0);
});

test('JSON inválido va directo a la DLT del grupo, con consumidor, fechaError y error', async () => {
  const f = kafkaFalso();
  let llamadas = 0;
  await iniciarConsumidor({ clientId: 'c', groupId: 'report', kafka: f.kafka, senales: false, procesar: async () => { llamadas++; } });
  await f.entregar('{ esto no es JSON');
  assert.equal(llamadas, 0);
  assert.equal(f.dlt.length, 1);
  assert.equal(f.dlt[0].topic, 'pedidos.eventos.report.dlt');
  const m = f.dlt[0].messages[0];
  assert.equal(header(m, 'consumidor'), 'report');
  assert.equal(header(m, 'motivo'), 'JSON invalido');
  assert.ok(Date.parse(header(m, 'fechaError')));
  assert.match(header(m, 'error'), /JSON/);
  assert.equal(header(m, 'offsetOrigen'), '7');
  assert.equal(m.value.toString(), '{ esto no es JSON');   // se conserva el mensaje original
});

test('cada grupo escribe en SU propia DLT', async () => {
  const f = kafkaFalso();
  await iniciarConsumidor({ clientId: 'c', groupId: 'audit', kafka: f.kafka, senales: false, procesar: async () => {} });
  await f.entregar('no json');
  assert.equal(f.dlt[0].topic, 'pedidos.eventos.audit.dlt');
  assert.equal(header(f.dlt[0].messages[0], 'consumidor'), 'audit');
});

test('un evento que no cumple el contrato (total no cuadra) va a la DLT con el motivo', async () => {
  const f = kafkaFalso();
  await iniciarConsumidor({ clientId: 'c', groupId: 'report', kafka: f.kafka, senales: false, procesar: async () => {} });
  await f.entregar(valido({ total: 5000 }));
  assert.equal(f.dlt.length, 1);
  assert.match(header(f.dlt[0].messages[0], 'motivo'), /no cuadra con items/);
});

test('error con reintentable=false va DIRECTO a la DLT, sin reintentos', async () => {
  const f = kafkaFalso();
  let intentos = 0;
  await iniciarConsumidor({ clientId: 'c', groupId: 'report', kafka: f.kafka, senales: false,
    procesar: async () => { intentos++; const e = new Error('transicion invalida X -> Y'); e.reintentable = false; throw e; } });
  await f.entregar(valido());
  assert.equal(intentos, 1);
  assert.equal(f.dlt.length, 1);
  assert.equal(header(f.dlt[0].messages[0], 'motivo'), 'transicion invalida X -> Y');
});

test('un error normal se reintenta 3 veces y luego va a la DLT', async () => {
  const f = kafkaFalso();
  let intentos = 0;
  await iniciarConsumidor({ clientId: 'c', groupId: 'report', kafka: f.kafka, senales: false,
    procesar: async () => { intentos++; throw new Error('base de datos caída'); } });
  await f.entregar(valido());
  assert.equal(intentos, 3);
  assert.equal(f.dlt.length, 1);
  assert.equal(header(f.dlt[0].messages[0], 'motivo'), 'agotados los reintentos');
  assert.match(header(f.dlt[0].messages[0], 'error'), /base de datos caída/);
});

test('si el 2.º intento funciona, no hay DLT', async () => {
  const f = kafkaFalso();
  let intentos = 0;
  await iniciarConsumidor({ clientId: 'c', groupId: 'report', kafka: f.kafka, senales: false,
    procesar: async () => { if (++intentos === 1) throw new Error('falla momentánea'); } });
  await f.entregar(valido());
  assert.equal(intentos, 2);
  assert.equal(f.dlt.length, 0);
});

test('mensaje sin valor (tombstone) va a la DLT sin romper el consumidor', async () => {
  const f = kafkaFalso();
  await iniciarConsumidor({ clientId: 'c', groupId: 'report', kafka: f.kafka, senales: false, procesar: async () => {} });
  await f.entregar(null);
  assert.equal(f.dlt.length, 1);
});

test('si la DLT no existe, el consumidor sigue (no bloquea la partición)', async () => {
  const f = kafkaFalso();
  const kafka = { ...f.kafka, producer: () => ({ connect: async () => {}, disconnect: async () => {}, send: async () => { throw new Error('UNKNOWN_TOPIC_OR_PARTITION'); } }) };
  let eachMessage;
  kafka.consumer = () => ({ events: { GROUP_JOIN: 'g' }, on() {}, connect: async () => {}, subscribe: async () => {}, disconnect: async () => {}, run: async ({ eachMessage: x }) => { eachMessage = x; } });
  await iniciarConsumidor({ clientId: 'c', groupId: 'report-v2', kafka, senales: false, procesar: async () => {} });
  await assert.doesNotReject(() => eachMessage({ message: { key: null, value: Buffer.from('roto'), headers: {}, offset: '1' }, partition: 0 }));
});
