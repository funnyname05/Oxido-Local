// Carga el catalogo inicial y los estados del reporte en Postgres.
// Idempotente (ON CONFLICT DO NOTHING): se puede ejecutar varias veces.
//
//   npm run db:seed
//
// Datos calcados de seedIfEmpty() y STATUSES en local-backend/db.js, para que
// Postgres arranque con exactamente el mismo contenido que SQLite.
'use strict';

const { Client } = require('pg');

const STATUSES = ['CREADO', 'ACEPTADO', 'EN_PREPARACION', 'DESPACHADO', 'ENTREGADO', 'CANCELADO'];

const PRODUCTS = [
  { productId: 'armas-ak47-chatarra-forjada', name: 'AK47 | Chatarra Forjada', category: 'armas', price: 4200, stock: 25, tag: 'Nuevo', imageKey: 'armas1' },
  { productId: 'armas-mp5a4-protocolo-nocturno', name: 'MP5A4 | Protocolo Nocturno', category: 'armas', price: 3100, stock: 3, tag: 'Últimas 3', imageKey: 'armas2' },
  { productId: 'armas-bolt-action-francotirador-oxido', name: 'Bolt Action | Francotirador Óxido', category: 'armas', price: 5400, stock: 10, tag: null, imageKey: 'armas3' },
  { productId: 'ropa-campera-chatarrero-del-desierto', name: 'Campera Chatarrero del Desierto', category: 'ropa', price: 1800, stock: 40, tag: 'Nuevo', imageKey: 'ropa1' },
  { productId: 'ropa-mascara-craneo-de-zorro', name: 'Máscara Cráneo de Zorro', category: 'ropa', price: 1350, stock: 30, tag: null, imageKey: 'ropa2' },
  { productId: 'ropa-casco-minero-reforzado', name: 'Casco Minero Reforzado', category: 'ropa', price: 990, stock: 60, tag: 'Popular', imageKey: 'ropa3' },
  { productId: 'herramientas-pico-oxido-radioactivo', name: 'Pico Óxido Radioactivo', category: 'herramientas', price: 950, stock: 80, tag: 'Popular', imageKey: 'herramientas1' },
  { productId: 'herramientas-puerta-blindada-bunker', name: 'Puerta Blindada Bunker', category: 'herramientas', price: 2600, stock: 20, tag: 'Nuevo', imageKey: 'herramientas2' },
  { productId: 'herramientas-hacha-filo-de-guerra', name: 'Hacha Filo de Guerra', category: 'herramientas', price: 1200, stock: 45, tag: null, imageKey: 'herramientas3' },
];

async function main() {
  const url = process.env.DATABASE_URL;
  if (!url) {
    console.error('Falta DATABASE_URL. Copia la linea de .env.example a tu .env');
    process.exit(1);
  }

  const client = new Client({ connectionString: url });
  await client.connect();

  try {
    const now = new Date().toISOString();

    await client.query('BEGIN');
    try {
      for (const p of PRODUCTS) {
        await client.query(
          `INSERT INTO products
             ("productId", name, category, price, stock, tag, "imageKey", active, "createdAt", "updatedAt")
           VALUES ($1, $2, $3, $4, $5, $6, $7, true, $8, $9)
           ON CONFLICT ("productId") DO NOTHING`,
          [p.productId, p.name, p.category, p.price, p.stock, p.tag, p.imageKey, now, now]
        );
      }

      for (const s of STATUSES) {
        await client.query(
          'INSERT INTO report_status (status, "count") VALUES ($1, 0) ON CONFLICT (status) DO NOTHING',
          [s]
        );
      }

      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    }

    const productos = (await client.query('SELECT count(*)::int AS c FROM products')).rows[0].c;
    const estados = (await client.query('SELECT count(*)::int AS c FROM report_status')).rows[0].c;
    console.log(`Seed listo: ${productos} productos, ${estados} estados.`);
  } finally {
    await client.end();
  }
}

main().catch((err) => {
  console.error('Error en el seed:', err.message);
  process.exit(1);
});
