# Imagen del frontend (SPA de Vite) servida por Caddy.
# El contexto de build es la RAIZ del repo porque rust_tiendaa vive ahi.
#
#   docker build -f deploy/aws/frontend/Dockerfile -t oxido-frontend .
#
# Vite hornea las VITE_* en el bundle: si cambia el redirect de Entra o la URL
# del API, hay que reconstruir la imagen (docker compose ... up -d --build).
FROM node:22-bookworm-slim AS build
WORKDIR /app

# Dependencias primero: si no cambia el lockfile, esta capa queda cacheada.
COPY rust_tiendaa/package.json rust_tiendaa/package-lock.json ./
RUN npm ci

COPY rust_tiendaa/ ./

ARG VITE_AZURE_CLIENT_ID
ARG VITE_AZURE_TENANT_ID
ARG VITE_AZURE_REDIRECT_URI
ARG VITE_AZURE_API_SCOPE
ARG VITE_API_URL=/api

ENV VITE_AZURE_CLIENT_ID=$VITE_AZURE_CLIENT_ID \
    VITE_AZURE_TENANT_ID=$VITE_AZURE_TENANT_ID \
    VITE_AZURE_REDIRECT_URI=$VITE_AZURE_REDIRECT_URI \
    VITE_AZURE_API_SCOPE=$VITE_AZURE_API_SCOPE \
    VITE_API_URL=$VITE_API_URL

RUN npm run build

# Servidor + proxy. El Caddyfile se monta desde el compose para poder
# cambiarlo sin reconstruir la imagen.
FROM caddy:2-alpine
COPY --from=build /app/dist /srv
EXPOSE 80 443
