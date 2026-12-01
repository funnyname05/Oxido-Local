// Capa de datos sobre PostgreSQL.
//
// El esquema NO se crea aqui: vive en db/migrations/*.sql y se aplica con
//   npm run db:up && npm run db:migrate && npm run db:seed
//
// Toda la API es asincrona (pool de conexiones). Para operaciones atomicas
// usar withTransaction(): presta un cliente del pool y hace BEGIN/COMMIT/
// ROLLBACK por ti, liberando el cliente al final.
const { Pool, types } = require('pg');

// --- Tipos de Postgres -> JS ---
// numeric (dinero, SUM, AVG) llega como string por defecto: lo pasamos a Number.
types.setTypeParser(1700, (v) => (v === null ? null : Number(v)));
// int8 / bigint (por ejemplo COUNT(*)) tambien llega como string.
types.setTypeParser(20, (v) => (v === null ? null : Number(v)));

const connectionString = process.env.DATABASE_URL;
if (!connectionString) {
  throw new Error(
    'Falta DATABASE_URL. Copia la linea de .env.example a tu .env y arranca Postgres con: npm run db:up'
  );
}

const pool = new Pool({
  connectionString,
  max: Number(process.env.PG_POOL_MAX || 10),
});

// Sin este listener, un corte de una conexion inactiva tumba el proceso.
pool.on('error', (err) => console.error('Postgres: error en conexion inactiva:', err.message));

const STATUSES = ['CREADO', 'ACEPTADO', 'EN_PREPARACION', 'DESPACHADO', 'ENTREGADO', 'CANCELADO'];

function query(text, params) {
  return pool.query(text, params);
}

async function withTransaction(fn) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    try { await client.query('ROLLBACK'); } catch { /* la conexion ya no sirve */ }
    throw err;
  } finally {
    client.release();
  }
}

// Comprueba que la BD responde y que las migraciones estan aplicadas.
async function checkSchema() {
  const { rows } = await pool.query(
    "SELECT to_regclass('public.schema_migrations') AS migraciones, to_regclass('public.products') AS productos"
  );
  if (!rows[0].migraciones || !rows[0].productos) {
    throw new Error('Faltan tablas: ejecuta las migraciones con  npm run db:migrate');
  }
}

async function close() {
  await pool.end();
}

module.exports = { pool, query, withTransaction, checkSchema, close, STATUSES };
