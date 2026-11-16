const { db, STATUSES } = require('./db');

const ACTIVE_STATUSES = ['CREADO', 'ACEPTADO', 'EN_PREPARACION', 'DESPACHADO'];

function nonNegative(n) { return Math.max(0, n ?? 0); }
function round1(n) { return Math.round(n * 10) / 10; }

function hourKey(iso) {
  // iso like 2026-11-11T15:12:54.361Z
  return iso.slice(0, 13); // YYYY-MM-DDTHH
}
function dayKey(iso) { return iso.slice(0, 10); }

const getOrderState = db.prepare('SELECT * FROM report_order_state WHERE orderId = ?');
const upsertOrderState = db.prepare(`INSERT INTO report_order_state(orderId,status,createdAt,deliveredAt,customerId,accepted,saleHour,saleOrders,saleRevenue)
  VALUES (@orderId,@status,@createdAt,@deliveredAt,@customerId,@accepted,@saleHour,@saleOrders,@saleRevenue)
  ON CONFLICT(orderId) DO UPDATE SET status=excluded.status, createdAt=COALESCE(excluded.createdAt,report_order_state.createdAt),
    deliveredAt=COALESCE(excluded.deliveredAt,report_order_state.deliveredAt), customerId=COALESCE(excluded.customerId,report_order_state.customerId),
    accepted=excluded.accepted, saleHour=excluded.saleHour, saleOrders=excluded.saleOrders, saleRevenue=excluded.saleRevenue`);

const incStatus = db.prepare('UPDATE report_status SET count = MAX(0, count + ?) WHERE status = ?');
const getStatus = db.prepare('SELECT status,count FROM report_status');
const incSalesHour = db.prepare(`INSERT INTO report_sales_hour(hour,orders,revenue) VALUES (?,?,?)
  ON CONFLICT(hour) DO UPDATE SET orders=MAX(0,report_sales_hour.orders+excluded.orders), revenue=report_sales_hour.revenue+excluded.revenue`);
const incLeadDay = db.prepare(`INSERT INTO report_lead_day(day,delivered,totalMs) VALUES (?,?,?)
  ON CONFLICT(day) DO UPDATE SET delivered=MAX(0,report_lead_day.delivered+excluded.delivered), totalMs=report_lead_day.totalMs+excluded.totalMs`);
const incProduct = db.prepare(`INSERT INTO report_products(productId,name,units,revenue) VALUES (?,?,?,?)
  ON CONFLICT(productId) DO UPDATE SET name=COALESCE(excluded.name,report_products.name), units=MAX(0,report_products.units+excluded.units), revenue=report_products.revenue+excluded.revenue`);
const decProduct = db.prepare(`UPDATE report_products SET units=MAX(0,units-?), revenue=revenue-? WHERE productId=?`);
const addCustomer = db.prepare('INSERT OR IGNORE INTO report_customers(customerId) VALUES (?)');
const markProcessed = db.prepare('INSERT OR IGNORE INTO report_processed_events(eventId) VALUES (?)');
const isProcessed = db.prepare('SELECT 1 as x FROM report_processed_events WHERE eventId = ?');

function applyEventTx(e) {
  db.exec('BEGIN');
  try {
    if (isProcessed.get(e.eventId)) { db.exec('COMMIT'); return false; }
    const prev = getOrderState.get(e.pedidoId);
    const tipo = e.tipo; // PEDIDO_CREADO etc
    const toStatus = e.estadoNuevo;
    const fromStatus = prev ? prev.status : null;

    // status counts transition
    if (fromStatus && fromStatus !== toStatus) {
      incStatus.run(-1, fromStatus);
    }
    if (!fromStatus || fromStatus !== toStatus) {
      incStatus.run(1, toStatus);
    }

    let accepted = prev?.accepted ? 1 : 0;
    let saleHour = prev?.saleHour || null;
    let saleOrders = prev?.saleOrders || 0;
    let saleRevenue = prev?.saleRevenue || 0;
    let createdAt = prev?.createdAt || (tipo === 'PEDIDO_CREADO' ? e.fecha : null);
    let deliveredAt = prev?.deliveredAt || null;
    const customerId = prev?.customerId || e.clienteId;

    if (customerId) addCustomer.run(customerId);

    if (tipo === 'PEDIDO_CREADO') {
      createdAt = e.fecha;
    }

    if (tipo === 'PEDIDO_ACEPTADO') {
      accepted = 1;
      saleHour = hourKey(e.fecha);
      saleOrders = 1;
      saleRevenue = Number(e.total) || 0;
      incSalesHour.run(saleHour, 1, saleRevenue);
      for (const it of (e.items || [])) {
        const qty = Number(it.cantidad) || 0;
        const price = Number(it.precioUnitario) || 0;
        incProduct.run(it.productoId, it.nombre || it.productId, qty, qty * price);
      }
    }

    if (tipo === 'PEDIDO_CANCELADO' && accepted) {
      if (saleHour) incSalesHour.run(saleHour, -saleOrders, -saleRevenue);
      let items = e.items || [];
      if (!items.length) {
        const o = db.prepare('SELECT items FROM orders WHERE orderId=?').get(e.pedidoId);
        if (o) try { items = JSON.parse(o.items || '[]').map(it => ({ productoId: it.productId, cantidad: it.quantity, precioUnitario: it.price, nombre: it.name })); } catch {}
      }
      for (const it of items) {
        const qty = Number(it.cantidad || it.quantity) || 0;
        const price = Number(it.precioUnitario || it.price) || 0;
        const pid = it.productoId || it.productId;
        decProduct.run(qty, qty * price, pid);
      }
      accepted = 0;
      saleOrders = 0; saleRevenue = 0; saleHour = null;
    }

    if (tipo === 'PEDIDO_ENTREGADO') {
      deliveredAt = e.fecha;
      if (createdAt) {
        const ms = Date.parse(e.fecha) - Date.parse(createdAt);
        if (!Number.isNaN(ms) && ms >= 0) {
          incLeadDay.run(dayKey(e.fecha), 1, ms);
        }
      }
    }

    upsertOrderState.run({ orderId: e.pedidoId, status: toStatus, createdAt, deliveredAt, customerId, accepted, saleHour, saleOrders, saleRevenue });
    markProcessed.run(e.eventId);
    db.exec('COMMIT');
    return true;
  } catch (e) {
    try { db.exec('ROLLBACK'); } catch {}
    throw e;
  }
}

function applyReportEvent(e) {
  try { return applyEventTx(e); } catch (err) { console.error('report apply error', err.message); return false; }
}

function getSummary({ hours = 48, days = 14 } = {}) {
  hours = Math.min(Math.max(parseInt(hours,10)||48,1),168);
  days = Math.min(Math.max(parseInt(days,10)||14,1),90);
  const statusRows = getStatus.all();
  const statusCounts = Object.fromEntries(STATUSES.map(s => [s,0]));
  for (const r of statusRows) if (r.status in statusCounts) statusCounts[r.status] = nonNegative(r.count);

  const salesAll = db.prepare('SELECT hour,orders,revenue FROM report_sales_hour').all();
  const salesByKey = new Map(salesAll.map(it => [it.hour, it]));
  const salesByHour = [];
  for (let i = hours - 1; i >= 0; i--) {
    const hour = new Date(Date.now() - i * 3600000).toISOString().slice(0, 13);
    const it = salesByKey.get(hour);
    salesByHour.push({ hour, orders: nonNegative(it?.orders), revenue: nonNegative(it?.revenue) });
  }

  const cutoff = new Date(Date.now() - days * 86400000).toISOString().slice(0, 10);
  const leadRows = db.prepare('SELECT day,delivered,totalMs FROM report_lead_day WHERE day >= ? ORDER BY day ASC').all(cutoff);
  const leadByDay = leadRows.filter(it => it.delivered > 0).map(it => ({ day: it.day, delivered: it.delivered, avgMinutes: round1(it.totalMs / it.delivered / 60000) }));
  const leadTotals = db.prepare('SELECT SUM(delivered) as delivered, SUM(totalMs) as totalMs FROM report_lead_day').get();
  const totalDelivered = nonNegative(leadTotals?.delivered || 0);
  const totalMs = leadTotals?.totalMs || 0;

  const topProducts = db.prepare('SELECT productId,name,units,revenue FROM report_products WHERE units > 0 ORDER BY units DESC LIMIT 10').all()
    .map(it => ({ productId: it.productId, name: it.name || it.productId, units: it.units, revenue: nonNegative(it.revenue) }));

  const customers = db.prepare('SELECT COUNT(*) as c FROM report_customers').get().c;
  const totalsRevenue = nonNegative(salesAll.reduce((s,it)=>s+(it.revenue||0),0));
  const totalsConfirmed = nonNegative(salesAll.reduce((s,it)=>s+(it.orders||0),0));

  return {
    totals: {
      orders: STATUSES.reduce((sum,s)=>sum+statusCounts[s],0),
      activeOrders: ACTIVE_STATUSES.reduce((sum,s)=>sum+statusCounts[s],0),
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
