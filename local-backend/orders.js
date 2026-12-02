const crypto = require('node:crypto');
const { query, withTransaction } = require('./db');
const { publishEvent } = require('./kafka');
const path = require('path');
const sharedPath = path.join(__dirname, '..', 'kafka-local', 'kafka', 'shared');
const { crearEvento, validar } = require(path.join(sharedPath, 'dto.js'));
const { PEDIDOS } = require(path.join(sharedPath, 'topics.js'));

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
const MAX_LINES = 20;
const MAX_QTY = 99;

const hasAny = (roles, ...allowed) => roles.some(r => allowed.includes(r));

// Error de negocio lanzado DENTRO de una transaccion: al lanzarse, withTransaction
// hace ROLLBACK (deshace, por ejemplo, un descuento de stock a medias) y aqui se
// traduce a su codigo HTTP.
class HttpError extends Error {
  constructor(status, body) {
    super(body.error);
    this.name = 'HttpError';
    this.status = status;
    this.body = body;
  }
}

function mapOrderRow(row) {
  if (!row) return row;
  return {
    ...row,
    items: JSON.parse(row.items || '[]'),
    history: JSON.parse(row.history || '[]'),
    deliveredAt: row.deliveredAt || undefined,
  };
}

function historyEntry(status, at, user) {
  return { status, at, by: user.email, byName: user.name, byId: user.id, role: user.role, ip: user.ip };
}

async function emitOrderEvent(order, previousStatus, actor, tipoOverride) {
  const tipo = tipoOverride || STATUS_TO_TIPO[order.status];
  if (!tipo) return;
  const items = (order.items || []).map(it => ({
    productoId: it.productId,
    nombre: it.name,
    categoria: it.category || (String(it.productId).split('-')[0] || 'OTROS').toUpperCase(),
    cantidad: it.quantity,
    precioUnitario: it.price,
  }));
  const evento = crearEvento({
    eventId: crypto.randomUUID(),
    tipo,
    fecha: new Date().toISOString(),
    pedidoId: order.orderId,
    clienteId: order.customerId,
    total: order.total,
    actor: { usuarioId: actor.id || order.customerId, rol: actor.role === 'Admin' ? 'ADMIN' : actor.role === 'Operador' ? 'OPERADOR' : 'CLIENTE' },
    estadoAnterior: previousStatus || (tipo === 'PEDIDO_CREADO' ? null : previousStatus),
    estadoNuevo: order.status,
    items: tipo === 'PEDIDO_CREADO' ? items : items, // include for richness; dto allows
    canal: 'WEB',
  });
  // For non-creado, dto validation of items/total consistency still applies if items present; ensure items present with correct sums
  if (tipo !== 'PEDIDO_CREADO') {
    // keep items & total consistent
    evento.items = items;
    evento.total = order.total;
  }
  // fix estadoAnterior for transitions
  if (tipo === 'PEDIDO_CREADO') evento.estadoAnterior = null;
  else evento.estadoAnterior = previousStatus;

  const errs = validar(evento);
  if (errs.length) {
    console.error('Evento inválido, no publicado:', errs, evento);
    return;
  }
  try {
    await publishEvent(PEDIDOS, evento, { correlationId: order.orderId });
  } catch (err) {
    console.error('No se pudo publicar evento Kafka:', err.message);
  }
}

function register(app, authMiddleware) {
  app.post('/orders', authMiddleware, async (req, res) => {
    const user = req.user;
    const roles = req.roles;
    if (!hasAny(roles, 'Cliente', 'Operador')) return res.status(403).json({ error: 'Solo Cliente u Operador pueden crear pedidos' });
    const body = req.body || {};
    if (!Array.isArray(body.items) || body.items.length === 0) return res.status(400).json({ error: 'items debe ser un arreglo con al menos un producto' });

    const quantities = new Map();
    for (const line of body.items) {
      if (typeof line?.productId !== 'string' || !line.productId) return res.status(400).json({ error: 'Cada línea necesita un productId' });
      if (!Number.isInteger(line.quantity) || line.quantity < 1 || line.quantity > MAX_QTY) return res.status(400).json({ error: `quantity debe ser un entero entre 1 y ${MAX_QTY}` });
      quantities.set(line.productId, (quantities.get(line.productId) ?? 0) + line.quantity);
    }
    if (quantities.size > MAX_LINES) return res.status(400).json({ error: `Un pedido admite hasta ${MAX_LINES} productos distintos` });

    const ids = [...quantities.keys()];
    const products = (await query('SELECT * FROM products WHERE "productId" = ANY($1::text[])', [ids])).rows;
    const pmap = new Map(products.map(p => [p.productId, p]));
    const items = [];
    for (const [productId, quantity] of quantities) {
      const product = pmap.get(productId);
      if (!product || !product.active) return res.status(404).json({ error: `Producto no disponible: ${productId}` });
      if (product.stock < quantity) return res.status(409).json({ error: `Stock insuficiente para "${product.name}" (disponible: ${product.stock})` });
      items.push({ productId, name: product.name, price: product.price, quantity, category: product.category });
    }

    const now = new Date().toISOString();
    const order = {
      orderId: crypto.randomUUID(),
      customerId: user.id,
      customerName: user.name,
      customerEmail: user.email,
      items,
      total: items.reduce((sum, it) => sum + it.price * it.quantity, 0),
      status: 'CREADO',
      createdAt: now,
      updatedAt: now,
      history: [historyEntry('CREADO', now, { ...user, ip: req.ip })],
    };

    await query(
      `INSERT INTO orders
         ("orderId", "customerId", "customerName", "customerEmail", items, total, status, "createdAt", "updatedAt", "deliveredAt", history)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
      [order.orderId, order.customerId, order.customerName, order.customerEmail,
       JSON.stringify(order.items), order.total, order.status, order.createdAt, order.updatedAt, null,
       JSON.stringify(order.history)]
    );

    const stored = mapOrderRow((await query('SELECT * FROM orders WHERE "orderId" = $1', [order.orderId])).rows[0]);
    await emitOrderEvent(stored, null, { ...user, role: user.role || (roles.includes('Operador') ? 'Operador' : 'Cliente') });
    res.status(201).json(stored);
  });

  app.get('/orders', authMiddleware, async (req, res) => {
    const user = req.user; const roles = req.roles;
    const isStaff = hasAny(roles, 'Operador', 'Admin');
    let rows;
    if (isStaff) {
      const status = req.query.status;
      if (status) {
        if (!STATUSES.includes(status)) return res.status(400).json({ error: `status debe ser uno de: ${STATUSES.join(', ')}` });
        rows = (await query('SELECT * FROM orders WHERE status = $1 ORDER BY "createdAt" DESC LIMIT 500', [status])).rows;
      } else {
        rows = (await query('SELECT * FROM orders ORDER BY "createdAt" DESC LIMIT 500')).rows;
      }
    } else if (hasAny(roles, 'Cliente')) {
      rows = (await query('SELECT * FROM orders WHERE "customerId" = $1 ORDER BY "createdAt" DESC LIMIT 500', [user.id])).rows;
    } else {
      return res.status(403).json({ error: 'Tu rol no tiene acceso a los pedidos' });
    }
    res.json({ items: rows.map(mapOrderRow) });
  });

  app.get('/orders/:id', authMiddleware, async (req, res) => {
    const user = req.user; const roles = req.roles;
    const isStaff = hasAny(roles, 'Operador', 'Admin');
    if (!isStaff && !hasAny(roles, 'Cliente')) return res.status(403).json({ error: 'Tu rol no tiene acceso a los pedidos' });
    const row = (await query('SELECT * FROM orders WHERE "orderId" = $1', [req.params.id])).rows[0];
    if (!row || (!isStaff && row.customerId !== user.id)) return res.status(404).json({ error: 'Pedido no encontrado' });
    res.json(mapOrderRow(row));
  });

  app.put('/orders/:id/status', authMiddleware, async (req, res) => {
    const user = { ...req.user, ip: req.ip }; const roles = req.roles;
    const next = req.body?.status;
    if (!STATUSES.includes(next)) return res.status(400).json({ error: `status debe ser uno de: ${STATUSES.join(', ')}` });

    let result;
    try {
      result = await withTransaction(async (c) => {
        // FOR UPDATE bloquea la fila hasta el COMMIT. Dos cambios de estado
        // concurrentes sobre el mismo pedido se serializan: el segundo espera y
        // vuelve a leer el estado ya actualizado, en vez de partir de uno viejo
        // y descontar el stock dos veces.
        const row = (await c.query('SELECT * FROM orders WHERE "orderId" = $1 FOR UPDATE', [req.params.id])).rows[0];
        if (!row) throw new HttpError(404, { error: 'Pedido no encontrado' });

        const order = mapOrderRow(row);
        const isStaff = hasAny(roles, 'Operador', 'Admin');
        const isOwnerCancel = hasAny(roles, 'Cliente') && order.customerId === user.id && next === 'CANCELADO' && order.status === 'CREADO';
        if (!isStaff && !isOwnerCancel) {
          if (hasAny(roles, 'Cliente') && order.customerId !== user.id) throw new HttpError(404, { error: 'Pedido no encontrado' });
          throw new HttpError(403, { error: 'No tienes permiso para realizar este cambio de estado' });
        }
        if (!TRANSITIONS[order.status].includes(next)) {
          throw new HttpError(409, { error: `No se puede pasar de ${order.status} a ${next}` });
        }

        if (next === 'ACEPTADO') {
          for (const it of order.items) {
            const info = await c.query(
              'UPDATE products SET stock = stock - $1 WHERE "productId" = $2 AND stock >= $1',
              [it.quantity, it.productId]
            );
            if (info.rowCount === 0) throw new HttpError(409, { error: `Stock insuficiente o producto no disponible: "${it.name}"` });
          }
        } else if (next === 'CANCELADO' && STOCK_HELD.includes(order.status)) {
          for (const it of order.items) {
            const info = await c.query('UPDATE products SET stock = stock + $1 WHERE "productId" = $2', [it.quantity, it.productId]);
            if (info.rowCount === 0) throw new HttpError(409, { error: `El producto "${it.name}" ya no existe en el catálogo` });
          }
        }

        const now = new Date().toISOString();
        const history = [...(order.history || []), historyEntry(next, now, { ...user, role: user.role || roles[0] })];
        const deliveredAt = next === 'ENTREGADO' ? now : (order.deliveredAt || null);
        const upd = await c.query(
          'UPDATE orders SET status = $1, "updatedAt" = $2, "deliveredAt" = $3, history = $4 WHERE "orderId" = $5 AND status = $6',
          [next, now, deliveredAt, JSON.stringify(history), order.orderId, order.status]
        );
        // Defensa extra ademas del FOR UPDATE: si otro proceso cambio el estado,
        // no se confirma nada (withTransaction hace ROLLBACK del stock incluido).
        if (upd.rowCount === 0) {
          throw new HttpError(409, { error: 'El pedido cambió de estado mientras lo editabas. Recarga la lista.' });
        }
        const updated = mapOrderRow((await c.query('SELECT * FROM orders WHERE "orderId" = $1', [order.orderId])).rows[0]);
        return {
          ok: true,
          previous: order.status,
          updated,
          actor: { ...user, role: user.role || (roles.includes('Admin') ? 'Admin' : roles.includes('Operador') ? 'Operador' : 'Cliente') },
        };
      });
    } catch (e) {
      if (e instanceof HttpError) return res.status(e.status).json(e.body);
      console.error('status change error', e);
      return res.status(500).json({ error: 'Error interno del servidor' });
    }

    await emitOrderEvent(result.updated, result.previous, result.actor);
    res.json(result.updated);
  });
}

module.exports = { register, emitOrderEvent };
