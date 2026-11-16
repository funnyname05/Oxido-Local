const { DatabaseSync } = require('node:sqlite');
const path = require('node:path');
const fs = require('node:fs');

const dataDir = path.join(__dirname, 'data');
if (!fs.existsSync(dataDir)) fs.mkdirSync(dataDir, { recursive: true });
const dbPath = path.join(dataDir, 'app.db');
const db = new DatabaseSync(dbPath);
db.exec('PRAGMA journal_mode = WAL;');
db.exec('PRAGMA foreign_keys = ON;');

db.exec(`
CREATE TABLE IF NOT EXISTS products (
  productId TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  category TEXT NOT NULL,
  price REAL NOT NULL,
  stock INTEGER NOT NULL,
  tag TEXT,
  imageKey TEXT,
  active INTEGER NOT NULL DEFAULT 1,
  createdAt TEXT,
  updatedAt TEXT
);
CREATE TABLE IF NOT EXISTS orders (
  orderId TEXT PRIMARY KEY,
  customerId TEXT NOT NULL,
  customerName TEXT,
  customerEmail TEXT,
  items TEXT NOT NULL,
  total REAL NOT NULL,
  status TEXT NOT NULL,
  createdAt TEXT NOT NULL,
  updatedAt TEXT NOT NULL,
  deliveredAt TEXT,
  history TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_orders_customer ON orders(customerId);
CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status);
CREATE INDEX IF NOT EXISTS idx_orders_createdAt ON orders(createdAt);
CREATE TABLE IF NOT EXISTS notifications (
  customerId TEXT NOT NULL,
  notificationId TEXT NOT NULL,
  orderId TEXT NOT NULL,
  status TEXT NOT NULL,
  message TEXT NOT NULL,
  read INTEGER NOT NULL DEFAULT 0,
  createdAt TEXT NOT NULL,
  PRIMARY KEY (customerId, notificationId)
);
CREATE INDEX IF NOT EXISTS idx_notifications_created ON notifications(customerId, createdAt DESC);
CREATE TABLE IF NOT EXISTS audit_events (
  eventId TEXT PRIMARY KEY,
  orderId TEXT NOT NULL,
  eventType TEXT NOT NULL,
  at TEXT NOT NULL,
  fromStatus TEXT,
  toStatus TEXT NOT NULL,
  actorEmail TEXT,
  actorName TEXT,
  actorRole TEXT,
  sourceIp TEXT,
  customerEmail TEXT,
  customerName TEXT,
  orderTotal REAL
);
CREATE INDEX IF NOT EXISTS idx_audit_at ON audit_events(at);
CREATE INDEX IF NOT EXISTS idx_audit_order ON audit_events(orderId, at);
CREATE INDEX IF NOT EXISTS idx_audit_type ON audit_events(eventType);
CREATE INDEX IF NOT EXISTS idx_audit_actor ON audit_events(actorEmail);

-- report aggregates
CREATE TABLE IF NOT EXISTS report_meta (
  key TEXT PRIMARY KEY,
  value TEXT
);
CREATE TABLE IF NOT EXISTS report_status (
  status TEXT PRIMARY KEY,
  count INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS report_sales_hour (
  hour TEXT PRIMARY KEY,
  orders INTEGER NOT NULL DEFAULT 0,
  revenue REAL NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS report_lead_day (
  day TEXT PRIMARY KEY,
  delivered INTEGER NOT NULL DEFAULT 0,
  totalMs REAL NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS report_products (
  productId TEXT PRIMARY KEY,
  name TEXT,
  units INTEGER NOT NULL DEFAULT 0,
  revenue REAL NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS report_customers (
  customerId TEXT PRIMARY KEY
);
CREATE TABLE IF NOT EXISTS report_order_state (
  orderId TEXT PRIMARY KEY,
  status TEXT,
  createdAt TEXT,
  deliveredAt TEXT,
  customerId TEXT,
  accepted INTEGER NOT NULL DEFAULT 0,
  saleHour TEXT,
  saleOrders INTEGER NOT NULL DEFAULT 0,
  saleRevenue REAL NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS report_processed_events (
  eventId TEXT PRIMARY KEY
);
`);

const STATUSES = ['CREADO', 'ACEPTADO', 'EN_PREPARACION', 'DESPACHADO', 'ENTREGADO', 'CANCELADO'];
const initStatus = db.prepare('INSERT OR IGNORE INTO report_status(status,count) VALUES (?,0)');
for (const s of STATUSES) initStatus.run(s);

function seedIfEmpty() {
  const count = db.prepare('SELECT COUNT(*) as c FROM products').get().c;
  if (count > 0) return;
  const now = new Date().toISOString();
  const products = [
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
  const stmt = db.prepare(`INSERT INTO products (productId,name,category,price,stock,tag,imageKey,active,createdAt,updatedAt)
    VALUES (@productId,@name,@category,@price,@stock,@tag,@imageKey,1,@createdAt,@updatedAt)`);
  db.exec('BEGIN');
  try {
    for (const r of products) stmt.run({ ...r, createdAt: now, updatedAt: now });
    db.exec('COMMIT');
  } catch (e) {
    db.exec('ROLLBACK');
    throw e;
  }
}

seedIfEmpty();

module.exports = { db, dbPath, STATUSES, seedIfEmpty };
