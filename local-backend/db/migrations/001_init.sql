-- ============================================================================
--  001_init.sql - esquema equivalente a local-backend/db.js (SQLite) para
--  PostgreSQL 16.
--
--  Decisiones de tipos (fase 1: sin tocar el codigo de la aplicacion):
--    * dinero  : numeric(12,2) en vez de REAL -> sin errores de coma flotante
--    * flags   : boolean en vez de INTEGER 0/1
--    * fechas  : text (las mismas cadenas ISO que hoy) -> timestamptz en fase 2
--    * JSON    : text (items / history)               -> jsonb en fase 2
--    * nombres : se conservan en camelCase; por eso SIEMPRE van entre comillas
--                dobles en las consultas ("customerId", "orderId", ...)
--
--  Sin IF NOT EXISTS a proposito: cada migracion se aplica una sola vez y
--  db/migrate.js la registra en schema_migrations.
-- ============================================================================

-- ---------------------------------------------------------------------------
--  Negocio
-- ---------------------------------------------------------------------------
CREATE TABLE products (
  "productId" text PRIMARY KEY,
  name        text NOT NULL,
  category    text NOT NULL,
  price       numeric(12,2) NOT NULL,
  stock       integer NOT NULL,
  tag         text,
  "imageKey"  text,
  active      boolean NOT NULL DEFAULT true,
  "createdAt" text,
  "updatedAt" text
);

CREATE TABLE orders (
  "orderId"       text PRIMARY KEY,
  "customerId"    text NOT NULL,
  "customerName"  text,
  "customerEmail" text,
  items           text NOT NULL,
  total           numeric(12,2) NOT NULL,
  status          text NOT NULL,
  "createdAt"     text NOT NULL,
  "updatedAt"     text NOT NULL,
  "deliveredAt"   text,
  history         text NOT NULL
);

CREATE INDEX idx_orders_customer  ON orders ("customerId");
CREATE INDEX idx_orders_status    ON orders (status);
CREATE INDEX idx_orders_createdAt ON orders ("createdAt");

CREATE TABLE notifications (
  "customerId"     text NOT NULL,
  "notificationId" text NOT NULL,
  "orderId"        text NOT NULL,
  status           text NOT NULL,
  message          text NOT NULL,
  "read"           boolean NOT NULL DEFAULT false,
  "createdAt"      text NOT NULL,
  PRIMARY KEY ("customerId", "notificationId")
);

CREATE INDEX idx_notifications_created ON notifications ("customerId", "createdAt" DESC);

CREATE TABLE audit_events (
  "eventId"       text PRIMARY KEY,
  "orderId"       text NOT NULL,
  "eventType"     text NOT NULL,
  at              text NOT NULL,
  "fromStatus"    text,
  "toStatus"      text NOT NULL,
  "actorEmail"    text,
  "actorName"     text,
  "actorRole"     text,
  "sourceIp"      text,
  "customerEmail" text,
  "customerName"  text,
  "orderTotal"    numeric(12,2)
);

CREATE INDEX idx_audit_at    ON audit_events (at);
CREATE INDEX idx_audit_order ON audit_events ("orderId", at);
CREATE INDEX idx_audit_type  ON audit_events ("eventType");
CREATE INDEX idx_audit_actor ON audit_events ("actorEmail");

-- ---------------------------------------------------------------------------
--  Proyeccion / reportes (se reconstruyen desde Kafka; se pueden borrar)
-- ---------------------------------------------------------------------------
CREATE TABLE report_meta (
  "key"   text PRIMARY KEY,
  "value" text
);

CREATE TABLE report_status (
  status  text PRIMARY KEY,
  "count" integer NOT NULL DEFAULT 0
);

CREATE TABLE report_sales_hour (
  hour    text PRIMARY KEY,
  orders  integer NOT NULL DEFAULT 0,
  revenue numeric(12,2) NOT NULL DEFAULT 0
);

CREATE TABLE report_lead_day (
  day       text PRIMARY KEY,
  delivered integer NOT NULL DEFAULT 0,
  "totalMs" numeric(14,2) NOT NULL DEFAULT 0
);

CREATE TABLE report_products (
  "productId" text PRIMARY KEY,
  name        text,
  units       integer NOT NULL DEFAULT 0,
  revenue     numeric(12,2) NOT NULL DEFAULT 0
);

CREATE TABLE report_customers (
  "customerId" text PRIMARY KEY
);

CREATE TABLE report_order_state (
  "orderId"     text PRIMARY KEY,
  status        text,
  "createdAt"   text,
  "deliveredAt" text,
  "customerId"  text,
  accepted      boolean NOT NULL DEFAULT false,
  "saleHour"    text,
  "saleOrders"  integer NOT NULL DEFAULT 0,
  "saleRevenue" numeric(12,2) NOT NULL DEFAULT 0
);

-- Idempotencia del consumidor: un eventId se aplica una sola vez
CREATE TABLE report_processed_events (
  "eventId" text PRIMARY KEY
);
