// Proyeccion de los eventos de Kafka sobre las tablas report_*.
//
// Cada evento se aplica dentro de UNA transaccion: o se cuenta todo (estado,
// contadores, productos, lead time) o no se cuenta nada. La tabla
// report_processed_events garantiza idempotencia si Kafka reentrega el mismo
// evento (eventId repetido = se ignora).
const { query, withTransaction, STATUSES } = require('./db');

const ACTIVE_STATUSES = ['CREADO', 'ACEPTADO', 'EN_PREPARACION', 'DESPACHADO'];

function nonNegative(n) { return Math.max(0, n ?? 0); }
function round1(n) { return Math.round(n * 10) / 10; }

function hourKey(iso) {
  // iso like 2026-11-11T15:12:54.361Z
  return iso.slice(0, 13); // YYYY-MM-DDTHH
}
function dayKey(iso) { return iso.slice(0, 10); }

// En SQLite era MAX(0, x); en Postgres MAX() solo es agregada y el equivalente
// escalar es GREATEST(). Esta es la traduccion que hay que recordar.
const SQL = {
  incStatus: 'UPDATE report_status SET "count" = GREATEST(0, "count" + $1) WHERE status = $2',
  getStatus: 'SELECT status, "count" FROM report_status',
  incSalesHour: `INSERT INTO report_sales_hour (hour, orders, revenue) VALUES ($1, $2, $3)
    ON CONFLICT (hour) DO UPDATE SET
      orders  = GREATEST(0, report_sales_hour.orders + EXCLUDED.orders),
      revenue = report_sales_hour.revenue + EXCLUDED.revenue`,
  incLeadDay: `INSERT INTO report_lead_day (day, delivered, "totalMs") VALUES ($1, $2, $3)
    ON CONFLICT (day) DO UPDATE SET
      delivered  = GREATEST(0, report_lead_day.delivered + EXCLUDED.delivered),
      "totalMs"  = report_lead_day."totalMs" + EXCLUDED."totalMs"`,
  incProduct: `INSERT INTO report_products ("productId", name, units, revenue) VALUES ($1, $2, $3, $4)
    ON CONFLICT ("productId") DO UPDATE SET
      name    = COALESCE(EXCLUDED.name, report_products.name),
      units   = GREATEST(0, report_products.units + EXCLUDED.units),
      revenue = report_products.revenue + EXCLUDED.revenue`,
  decProduct: 'UPDATE report_products SET units = GREATEST(0, units - $1), revenue = revenue - $2 WHERE "productId" = $3',
  addCustomer: 'INSERT INTO report_customers ("customerId") VALUES ($1) ON CONFLICT DO NOTHING',
  markProcessed: 'INSERT INTO report_processed_events ("eventId") VALUES ($1) ON CONFLICT DO NOTHING',
  upsertOrderState: `INSERT INTO report_order_state
      ("orderId", status, "createdAt", "deliveredAt", "customerId", accepted, "saleHour", "saleOrders", "saleRevenue")
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
    ON CONFLICT ("orderId") DO UPDATE SET
      status        = EXCLUDED.status,
      "createdAt"   = COALESCE(EXCLUDED."createdAt", report_order_state."createdAt"),
      "deliveredAt" = COALESCE(EXCLUDED."deliveredAt", report_order_state."deliveredAt"),
      "customerId"  = COALESCE(EXCLUDED."customerId", report_order_state."customerId"),
      accepted      = EXCLUDED.accepted,
      "saleHour"    = EXCLUDED."saleHour",
      "saleOrders"  = EXCLUDED."saleOrders",
      "saleRevenue" = EXCLUDED."saleRevenue"`,
};

async function applyEventTx(e) {
  return withTransaction(async (c) => {
    const processed = await c.query(
      'SELECT 1 AS x FROM report_processed_events WHERE "eventId" = $1',
      [e.eventId]
    );
    if (processed.rowCount > 0) return false; // ya aplicado: idempotencia

    const prevRes = await c.query('SELECT * FROM report_order_state WHERE "orderId" = $1', [e.pedidoId]);
    const prev = prevRes.rows[0] || null;

    const tipo = e.tipo; // PEDIDO_CREADO etc
    const toStatus = e.estadoNuevo;
    const fromStatus = prev ? prev.status : null;

    // status counts transition
    if (fromStatus && fromStatus !== toStatus) {
      await c.query(SQL.incStatus, [-1, fromStatus]);
    }
    if (!fromStatus || fromStatus !== toStatus) {
      await c.query(SQL.incStatus, [1, toStatus]);
    }

    let accepted = Boolean(prev?.accepted);
    let saleHour = prev?.saleHour || null;
    let saleOrders = prev?.saleOrders || 0;
    let saleRevenue = prev?.saleRevenue || 0;
    let createdAt = prev?.createdAt || (tipo === 'PEDIDO_CREADO' ? e.fecha : null);
    let deliveredAt = prev?.deliveredAt || null;
    const customerId = prev?.customerId || e.clienteId;

    if (customerId) await c.query(SQL.addCustomer, [customerId]);

    if (tipo === 'PEDIDO_CREADO') {
      createdAt = e.fecha;
    }

    if (tipo === 'PEDIDO_ACEPTADO') {
      accepted = true;
      saleHour = hourKey(e.fecha);
      saleOrders = 1;
      saleRevenue = Number(e.total) || 0;
      await c.query(SQL.incSalesHour, [saleHour, 1, saleRevenue]);
      for (const it of (e.items || [])) {
        const qty = Number(it.cantidad) || 0;
        const price = Number(it.precioUnitario) || 0;
        await c.query(SQL.incProduct, [it.productoId, it.nombre || it.productId, qty, qty * price]);
      }
    }

    if (tipo === 'PEDIDO_CANCELADO' && accepted) {
      if (saleHour) await c.query(SQL.incSalesHour, [saleHour, -saleOrders, -saleRevenue]);
      let items = e.items || [];
      if (!items.length) {
        const o = (await c.query('SELECT items FROM orders WHERE "orderId" = $1', [e.pedidoId])).rows[0];
        if (o) {
          try {
            items = JSON.parse(o.items || '[]').map((it) => ({
              productoId: it.productId,
              cantidad: it.quantity,
              precioUnitario: it.price,
              nombre: it.name,
            }));
          } catch { /* items corrupto: se ignora */ }
        }
      }
      for (const it of items) {
        const qty = Number(it.cantidad || it.quantity) || 0;
        const price = Number(it.precioUnitario || it.price) || 0;
        const pid = it.productoId || it.productId;
        await c.query(SQL.decProduct, [qty, qty * price, pid]);
      }
      accepted = false;
      saleOrders = 0; saleRevenue = 0; saleHour = null;
    }

    if (tipo === 'PEDIDO_ENTREGADO') {
      deliveredAt = e.fecha;
      if (createdAt) {
        const ms = Date.parse(e.fecha) - Date.parse(createdAt);
        if (!Number.isNaN(ms) && ms >= 0) {
          await c.query(SQL.incLeadDay, [dayKey(e.fecha), 1, ms]);
        }
      }
    }

    await c.query(SQL.upsertOrderState, [
      e.pedidoId, toStatus, createdAt, deliveredAt, customerId,
      accepted, saleHour, saleOrders, saleRevenue,
    ]);
    await c.query(SQL.markProcessed, [e.eventId]);
    return true;
  });
}

// Si la transaccion falla, el error se propaga: el consumidor debe poder
// reintentar y, agotados los intentos, mandar el evento a la DLT. Antes se
// devolvia false en silencio y el evento se perdia sin dejar rastro.
async function applyReportEvent(e) {
  return applyEventTx(e);
}

async function getSummary({ hours = 48, days = 14 } = {}) {
  hours = Math.min(Math.max(parseInt(hours, 10) || 48, 1), 168);
  days = Math.min(Math.max(parseInt(days, 10) || 14, 1), 90);

  const statusRows = (await query(SQL.getStatus)).rows;
  const statusCounts = Object.fromEntries(STATUSES.map((s) => [s, 0]));
  for (const r of statusRows) if (r.status in statusCounts) statusCounts[r.status] = nonNegative(r.count);

  const salesAll = (await query('SELECT hour, orders, revenue FROM report_sales_hour')).rows;
  const salesByKey = new Map(salesAll.map((it) => [it.hour, it]));
  const salesByHour = [];
  for (let i = hours - 1; i >= 0; i--) {
    const hour = new Date(Date.now() - i * 3600000).toISOString().slice(0, 13);
    const it = salesByKey.get(hour);
    salesByHour.push({ hour, orders: nonNegative(it?.orders), revenue: nonNegative(it?.revenue) });
  }

  const cutoff = new Date(Date.now() - days * 86400000).toISOString().slice(0, 10);
  const leadRows = (
    await query('SELECT day, delivered, "totalMs" FROM report_lead_day WHERE day >= $1 ORDER BY day ASC', [cutoff])
  ).rows;
  const leadByDay = leadRows
    .filter((it) => it.delivered > 0)
    .map((it) => ({ day: it.day, delivered: it.delivered, avgMinutes: round1(it.totalMs / it.delivered / 60000) }));

  const leadTotals = (
    await query('SELECT SUM(delivered) AS delivered, SUM("totalMs") AS "totalMs" FROM report_lead_day')
  ).rows[0];
  const totalDelivered = nonNegative(leadTotals?.delivered || 0);
  const totalMs = leadTotals?.totalMs || 0;

  const topProducts = (
    await query(
      'SELECT "productId", name, units, revenue FROM report_products WHERE units > 0 ORDER BY units DESC LIMIT 10'
    )
  ).rows.map((it) => ({
    productId: it.productId,
    name: it.name || it.productId,
    units: it.units,
    revenue: nonNegative(it.revenue),
  }));

  const customers = (await query('SELECT COUNT(*) AS c FROM report_customers')).rows[0].c;
  const totalsRevenue = nonNegative(salesAll.reduce((s, it) => s + (it.revenue || 0), 0));
  const totalsConfirmed = nonNegative(salesAll.reduce((s, it) => s + (it.orders || 0), 0));

  return {
    totals: {
      orders: STATUSES.reduce((sum, s) => sum + statusCounts[s], 0),
      activeOrders: ACTIVE_STATUSES.reduce((sum, s) => sum + statusCounts[s], 0),
      confirmedOrders: totalsConfirmed,
      revenue: totalsRevenue,
      customers,
    },
    statusCounts,
    salesByHour,
    leadTime: {
      avgMinutes: totalDelivered ? round1(totalMs / totalDelivered / 60000) : null,
      delivered: totalDelivered,
      byDay: leadByDay,
    },
    topProducts,
    generatedAt: new Date().toISOString(),
  };
}

module.exports = { applyReportEvent, getSummary };
