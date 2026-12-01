// Aplica db/migrations/*.sql en orden alfabetico y registra cada version en
// schema_migrations. Es idempotente: si una migracion ya esta aplicada, la salta.
//
//   npm run db:migrate
//
// Cada archivo se ejecuta dentro de una transaccion: si falla, no deja el
// esquema a medias. Requiere DATABASE_URL (ver .env.example).
'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { Client } = require('pg');

const MIGRATIONS_DIR = path.join(__dirname, 'migrations');

function databaseUrl() {
  const url = process.env.DATABASE_URL;
  if (!url) {
    console.error('Falta DATABASE_URL.');
    console.error('Copia la linea de .env.example a tu .env:');
    console.error('  DATABASE_URL=postgres://pedidos:pedidos@127.0.0.1:5432/pedidos');
    process.exit(1);
  }
  return url;
}

async function main() {
  const client = new Client({ connectionString: databaseUrl() });
  await client.connect();

  try {
    // Tabla de control: la crea la propia herramienta, no una migracion.
    await client.query(`
      CREATE TABLE IF NOT EXISTS schema_migrations (
        version    text PRIMARY KEY,
        applied_at timestamptz NOT NULL DEFAULT now()
      )
    `);

    const yaAplicadas = new Set(
      (await client.query('SELECT version FROM schema_migrations')).rows.map((r) => r.version)
    );

    const archivos = fs
      .readdirSync(MIGRATIONS_DIR)
      .filter((f) => f.endsWith('.sql'))
      .sort();

    if (archivos.length === 0) {
      console.log('No hay migraciones en db/migrations');
      return;
    }

    let aplicadas = 0;
    for (const archivo of archivos) {
      if (yaAplicadas.has(archivo)) {
        console.log(`=  ${archivo} (ya aplicada)`);
        continue;
      }

      const sql = fs.readFileSync(path.join(MIGRATIONS_DIR, archivo), 'utf8');
      console.log(`>  ${archivo}`);

      await client.query('BEGIN');
      try {
        await client.query(sql);
        await client.query('INSERT INTO schema_migrations (version) VALUES ($1)', [archivo]);
        await client.query('COMMIT');
        aplicadas++;
      } catch (err) {
        await client.query('ROLLBACK');
        throw err;
      }
    }

    console.log(
      aplicadas === 0
        ? 'Esquema al dia: no habia nada que aplicar.'
        : `Listo: ${aplicadas} migracion(es) aplicada(s).`
    );
  } finally {
    await client.end();
  }
}

main().catch((err) => {
  console.error('Error en la migracion:', err.message);
  if (err.code === 'ECONNREFUSED') {
    console.error('Hint: ¿esta levantado Postgres?  ->  npm run db:up');
  }
  process.exit(1);
});
