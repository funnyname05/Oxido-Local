const express = require('express');
const cors = require('cors');
const crypto = require('node:crypto');
const { db } = require('./db');
const { authMiddleware, optionalAuth, getRoles } = require('./auth');
const { getSummary, applyReportEvent } = require('./reporting');
const { publishEvent, kafka } = require('./kafka');

// reuse kafka-local shared contract
const sharedPath = require('path').join(__dirname, '..', 'kafka-local', 'kafka', 'shared');
const { crearEvento, validar } = require(require('path').join(sharedPath, 'dto.js'));
const { PEDIDOS, AUDIT_TIMELINE } = require(require('path').join(sharedPath, 'topics.js'));

const app = express();
app.use(cors());
app.use(express.json());

const PORT = process.env.PORT || 3000;

function jsonError(res, status, message) { return res.status(status).json({ error: message }); }

// ---------- helpers ----------
function getUser(req) {
  const claims = req.claims || {};
  const roles = getRoles(claims);
  const ROLE_PRIORITY = ['Admin', 'Operador', 'Cliente', 'Auditor'];
  return {
    id: claims.oid || claims.sub,
    name: claims.name,
    email: claims.preferred_username || claims.upn || claims.email,
    roles,
    role: ROLE_PRIORITY.find(r => roles.includes(r)),
    ip: req.headers['x-forwarded-for']?.split(',')[0]?.trim() || req.socket?.remoteAddress,
  };
}
const hasAny = (roles, ...allowed) => roles.some(r => allowed.includes(r));

const CATEGORIES = ['armas', 'ropa', 'herramientas'];
const STATUSES = ['CREADO', 'ACEPTADO', 'EN_PREPARACION', 'DESPACHADO', 'ENTREGADO', 'CANCELADO'];
const STATUS_TO_TIPO = {
  CREADO: 'PEDIDO_CREADO',
  ACEPTADO: 'PEDIDO_ACEPTADO',
  EN_PREPARACION: 'PEDIDO_EN_PREPARACION',
  DESPACHADO: 'PEDIDO_DESPACHADO',
  ENTREGADO: 'PEDIDO_ENTREGADO',
  CANCELADO: 'PEDIDO_CANCELADO',
};
const TRANSITIONS = {
  CREADO: ['ACEPTADO', 'CANCELADO'],
  ACEPTADO: ['EN_PREPARACION', 'CANCELADO'],
  EN_PREPARACION: ['DESPACHADO', 'CANCELADO'],
  DESPACHADO: ['ENTREGADO'],
  ENTREGADO: [],
  CANCELADO: [],
};
const STOCK_HELD = ['ACEPTADO', 'EN_PREPARACION'];

// ---------- /me ----------
app.get('/me', authMiddleware, (req, res) => {
  const claims = req.claims || {};
  res.json({ message: 'Token valido', name: claims.name, user: claims.preferred_username, roles: claims.roles, scope: claims.scp });
});

// ---------- catalog ----------
app.get('/catalog', (req, res) => {
  const category = req.query.category;
  let rows;
  if (category) {
    if (!CATEGORIES.includes(category)) return jsonError(res, 400, `category debe ser una de: ${CATEGORIES.join(', ')}`);
    rows = db.prepare('SELECT * FROM products WHERE category = ?').all(category);
  } else {
    rows = db.prepare('SELECT * FROM products').all();
  }
  const visible = rows.filter(p => p.active).map(p => ({...p, active: !!p.active})).sort((a,b)=>a.name.localeCompare(b.name));
  res.json({ items: visible });
});

app.post('/catalog', authMiddleware, (req, res) => {
  if (!hasAny(req.roles, 'Admin')) return jsonError(res, 403, 'Solo Admin puede crear productos');
  const body = req.body || {};
  for (const field of ['name','category','price','stock']) if (!(field in body)) return jsonError(res,400,`Falta el campo ${field}`);
  if (!CATEGORIES.includes(body.category)) return jsonError(res,400,`category debe ser una de: ${CATEGORIES.join(', ')}`);
  const slug = (text)=>String(text).normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase().replace(/[^a-z0-9]+/g,'-').replace(/^-+|-+$/g,'');
  const now = new Date().toISOString();
  const item = {
    productId: `${body.category}-${slug(body.name)}`,
    name: String(body.name).trim(),
    category: body.category,
    price: Number(body.price),
    stock: Number(body.stock),
    tag: body.tag || null,
    imageKey: body.imageKey || null,
    active: body.active ?? 1,
    createdAt: now, updatedAt: now,
  };
  try {
    db.prepare(`INSERT INTO products(productId,name,category,price,stock,tag,imageKey,active,createdAt,updatedAt)
      VALUES(@productId,@name,@category,@price,@stock,@tag,@imageKey,@active,@createdAt,@updatedAt)`).run({...item, active: item.active?1:0});
    res.status(201).json({...item, active: !!item.active});
  } catch (e) {
    if (String(e.message).includes('UNIQUE')) return jsonError(res,409,'Ya existe un producto con ese nombre en esa categoría');
    throw e;
  }
});

app.put('/catalog/:id', authMiddleware, (req, res) => {
  if (!hasAny(req.roles, 'Admin')) return jsonError(res, 403, 'Solo Admin puede editar productos');
  const id = req.params.id;
  const body = req.body || {};
  const existing = db.prepare('SELECT * FROM products WHERE productId=?').get(id);
  if (!existing) return jsonError(res,404,'Producto no encontrado');
  const allowed = ['name','category','price','stock','tag','imageKey','active'];
  const data = Object.fromEntries(Object.entries(body).filter(([k])=>allowed.includes(k)));
  if (Object.keys(data).length===0) return jsonError(res,400,`Envía al menos uno de: ${allowed.join(', ')}`);
  const updated = { ...existing, ...data, updatedAt: new Date().toISOString() };
  if ('name' in data) updated.name = String(data.name).trim();
  if ('tag' in data && (data.tag===null || data.tag==='')) updated.tag = null;
  db.prepare(`UPDATE products SET name=@name,category=@category,price=@price,stock=@stock,tag=@tag,imageKey=@imageKey,active=@active,updatedAt=@updatedAt WHERE productId=@productId`)
    .run({...updated, active: updated.active?1:0, productId:id});
  const row = db.prepare('SELECT * FROM products WHERE productId=?').get(id);
  res.json({...row, active: !!row.active});
});

app.delete('/catalog/:id', authMiddleware, (req, res) => {
  if (!hasAny(req.roles, 'Admin')) return jsonError(res, 403, 'Solo Admin puede eliminar productos');
  const id = req.params.id;
  const info = db.prepare('DELETE FROM products WHERE productId=?').run(id);
  if (info.changes===0) return jsonError(res,404,'Producto no encontrado');
  res.json({ deleted: id });
});

// ---------- notifications ----------
app.get('/notifications', authMiddleware, (req, res) => {
  const customerId = req.user.id;
  const items = db.prepare('SELECT * FROM notifications WHERE customerId=? ORDER BY createdAt DESC LIMIT 100').all(customerId)
    .map(n => ({...n, read: !!n.read}));
  res.json({ items, unread: items.filter(n=>!n.read).length });
});

app.put('/notifications/:id/read', authMiddleware, (req, res) => {
  const customerId = req.user.id;
  const id = req.params.id;
  const info = db.prepare('UPDATE notifications SET read=1 WHERE customerId=? AND notificationId=?').run(customerId,id);
  if (info.changes===0) return jsonError(res,404,'Notificación no encontrada');
  res.json({ notificationId: id, read: true });
});

// ---------- report ----------
app.get('/report/summary', authMiddleware, (req, res) => {
  if (!hasAny(req.roles, 'Admin')) return jsonError(res,403,'Solo Admin puede consultar los reportes');
  const summary = getSummary({ hours: req.query.hours, days: req.query.days });
  res.json(summary);
});

// ---------- audit ----------
app.get('/audit', authMiddleware, (req, res) => {
  // allow Admin/Auditor read-only
  if (!hasAny(req.roles, 'Admin', 'Auditor')) return jsonError(res,403,'No autorizado');
  const { user, type, from, to, orderId } = req.query;
  const limit = Math.min(parseInt(req.query.limit,10)||200, 500);
  let where = [];
  let params = {};
  if (orderId) { where.push('orderId = @orderId'); params.orderId = orderId; }
  else {
    if (from) { where.push('at >= @from'); params.from = from; }
    if (to) { where.push('at <= @to'); params.to = to; }
  }
  if (type) { where.push('eventType = @type'); params.type = type; }
  if (user) { where.push('LOWER(actorEmail) LIKE LOWER(@user)'); params.user = `%${user}%`; }
  const sql = `SELECT * FROM audit_events ${where.length? 'WHERE '+where.join(' AND '):''} ORDER BY at DESC LIMIT @limitPlus`;
  params.limitPlus = limit + 1;
  const rows = db.prepare(sql).all(params);
  const truncated = rows.length > limit;
  const items = (truncated ? rows.slice(0,limit):rows).map(r=>({
    ...r,
    fromStatus: r.fromStatus ?? null,
    actorEmail: r.actorEmail ?? undefined,
    actorName: r.actorName ?? undefined,
    actorRole: r.actorRole ?? undefined,
    sourceIp: r.sourceIp ?? undefined,
    customerEmail: r.customerEmail ?? undefined,
    customerName: r.customerName ?? undefined,
    orderTotal: r.orderTotal ?? undefined,
  }));
  res.json({ items, count: items.length, truncated });
});

app.get('/health', (_req,res)=>res.json({ok:true}));

// orders routes
require('./orders').register(app, authMiddleware);

async function start() {
  app.listen(PORT, () => console.log(`API local escuchando en http://localhost:${PORT}`));
  // start consumers in background with retry (Kafka may take time to be ready)
  const { startConsumers } = require('./consumers');
  const tryStart = async () => {
    try { await startConsumers(); }
    catch (err) {
      console.error('No se pudo iniciar consumidores Kafka, reintento en 5s:', err.message);
      setTimeout(tryStart, 5000);
    }
  };
  tryStart();
}

if (require.main === module) start();

module.exports = { app, PORT, db, publishEvent, getUser, hasAny, STATUS_TO_TIPO, TRANSITIONS, STOCK_HELD, crearEvento, validar, PEDIDOS, start };
