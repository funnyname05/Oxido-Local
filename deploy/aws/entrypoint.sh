#!/bin/sh
# Arranque del backend en la EC2: esquema + seed idempotentes y luego la API.
# Se ejecuta en cada reinicio del contenedor; no borra datos existentes.
set -e

echo "[entrypoint] aplicando migraciones..."
node db/migrate.js

echo "[entrypoint] sembrando catalogo (idempotente)..."
node db/seed.js

echo "[entrypoint] arrancando backend..."
exec node server.js
