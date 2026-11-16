# Pedidos360 · Kafka (todo local)

Mensajería de eventos del proyecto Óxido sobre **Kafka**, ejecutada 100 % en tu computador
(Docker + Node.js), sin ningún servicio de AWS. Parte del ejemplo `kafka/` visto en clase y lo
extiende con el contrato de evento v2, la regla de transiciones, KPIs completos, una DLT por
consumidor y el tópico `audit.timeline`.

```
bridge/generar.js ─┐                      ┌─> report  (groupId=report)  ─> KPIs ─> pedidos.eventos.report.dlt
bridge/producer.js ┴─> pedidos.eventos ───┤
 (mock de orders)     3 particiones       └─> audit   (groupId=audit)   ─> audit.timeline
                      key = pedidoId                                    └> pedidos.eventos.audit.dlt
```

## Estructura

| Carpeta | Qué contiene |
|---|---|
| `shared/` | Mensajería y contrato: `dto.js` (evento v2 + validación), `estados.js` (transiciones), `topics.js` (topología), `consumidor.js` (reintentos y DLT), `kafka.js` |
| `bridge/` | Publicadores: `generar.js` (volumen), `producer.js` (demos y errores), `eventos.js` (generación pura) |
| `report/` | `consumer.js` (regla de transiciones) y `kpis.js` (negocio puro: `aplicar` / `obtener`) |
| `audit/` | `consumer.js`: guarda cada evento y publica en `audit.timeline` |
| `admin/` | `setup.js` (crea tópicos), `topicos.js`, `server.js` (API de administración, lag) |
| `test/` | Pruebas automáticas (no necesitan Kafka) |

## Inicio rápido

Requisitos: Node.js 18+ y Docker Desktop.

```bash
npm install
npm run up          # ZooKeeper + Kafka + Kafka UI  ->  http://localhost:8080
npm run setup       # crea los 4 tópicos (alias: npm run topics)

npm run report      # terminal 1
npm run audit       # terminal 2
npm run producer    # terminal 3: 10 eventos de demo
```

Si cambias el contrato del evento, reinicia desde cero:
`npm run down && npm run up && npm run setup`.

> Variables de entorno: en Linux/macOS `PROCESS_DELAY_MS=12 npm run report`;
> en PowerShell `$env:PROCESS_DELAY_MS=12; npm run report` (y `Remove-Item Env:PROCESS_DELAY_MS` para quitarla).

## Contrato del evento v2

```json
{
  "eventId": "8ae4d8b2-498c-4423-a270-f99f4fec4e5e",
  "tipo": "PEDIDO_CREADO",
  "version": 2,
  "fecha": "2026-11-11T15:12:54.361Z",
  "pedidoId": "PED-MKOR-000003",
  "clienteId": "CLI-0397",
  "total": 4200,
  "actor": { "usuarioId": "CLI-0397", "rol": "CLIENTE" },
  "estadoAnterior": null,
  "estadoNuevo": "CREADO",
  "items": [{ "productoId": "PRD-001", "nombre": "AK47 | Chatarra Forjada", "categoria": "ARMAS", "cantidad": 1, "precioUnitario": 4200 }],
  "canal": "APP", "comuna": "Providencia", "sucursalId": "SUC-01"
}
```

- **Tipos**: `PEDIDO_CREADO`, `PEDIDO_ACEPTADO`, `PEDIDO_EN_PREPARACION`, `PEDIDO_DESPACHADO`, `PEDIDO_ENTREGADO`, `PEDIDO_CANCELADO`.
- **Key** del mensaje: `pedidoId` (todo el pedido va a la misma partición, así llega en orden). **Header**: `correlationId`.
- **Validación** (`shared/dto.js`): `version` = 2, `actor` con rol `CLIENTE|OPERADOR|ADMIN`, `canal` obligatorio,
  `estadoNuevo` coherente con `tipo`, `items` obligatorio en `PEDIDO_CREADO` con `cantidad > 0`,
  y `total` igual a la suma de `cantidad × precioUnitario`.
- **Transiciones** (`shared/estados.js`): `CREADO → ACEPTADO → EN_PREPARACION → DESPACHADO → ENTREGADO`;
  se puede cancelar hasta `EN_PREPARACION`; `ENTREGADO` y `CANCELADO` son finales.

## Tópicos

| Tópico | Part. | cleanup.policy | Retención | Key |
|---|---|---|---|---|
| `pedidos.eventos` | 3 | delete | 7 días · 512 MB por partición | pedidoId |
| `pedidos.eventos.report.dlt` | 3 | delete | 30 días | pedidoId |
| `pedidos.eventos.audit.dlt` | 3 | delete | 30 días | pedidoId |
| `audit.timeline` | 3 | compact,delete | 30 días | pedidoId |

Todo tópico nuevo se agrega en `shared/topics.js` y se crea con `npm run setup`.

## Prueba de 5.000 eventos

```bash
npm run generar                      # 5.000 eventos (~1.000 pedidos, fechas en las últimas 24 h)
npm run generar -- --eventos=2000    # menos mensajes si tarda demasiado
npm run generar -- --pedidos=500 --delay=50
```

`generar` publica en lotes, valida cada evento antes de enviarlo y al final muestra el reparto por
partición. Los pedidos más recientes quedan "en curso", así el panel de estados activos tiene datos.
El tiempo de procesamiento lo marca el consumidor: cada servicio imprime una línea de
`fin de ráfaga` con los mensajes, los segundos y los msg/s.

Para acercarte a **~1 minuto** (≈ 12 ms por mensaje con un solo consumidor):

```bash
VERBOSE=false PROCESS_DELAY_MS=12 npm run report
VERBOSE=false npm run audit
npm run generar
```

Calibra con tu equipo: ejecuta una vez con `PROCESS_DELAY_MS=0`, mira la línea `fin de ráfaga` y ajusta
el valor (o baja `--eventos`). Con 3 instancias del mismo grupo (una por partición) debería bajar a ~1/3.

## Casos de error (`npm run producer -- <opción>`)

| Opción | Qué publica | Dónde debe terminar |
|---|---|---|
| `--malo` | JSON roto + evento sin `pedidoId` | `report.dlt` **y** `audit.dlt` (header `consumidor` distinto) |
| `--total-malo` | `PEDIDO_CREADO` con total que no cuadra | `report.dlt` **y** `audit.dlt`, motivo `no cuadra con items` |
| `--salto` | un pedido CREADO → DESPACHADO | **solo** `report.dlt` (sin reintentos); audit lo guarda |
| `--falla` | evento válido que report no puede procesar | `report.dlt` tras 3 reintentos (1 s, 2 s, 4 s) |
| `--duplicado` | el mismo `PEDIDO_CREADO` dos veces (mismo `eventId`) | se cuenta **una** sola vez |

Cada mensaje en una DLT trae los headers `consumidor`, `fechaError`, `error` y `motivo`, además del
tópico, partición y offset de origen.

## Experimentos

- **Key** — `KEY_POR=eventId npm run producer -- 15` con 2 instancias de report:
  el mismo pedido se reparte entre particiones y aparecen "transiciones inválidas" falsas.
  Con la key por defecto (`pedidoId`) deben ser 0.
- **Idempotencia** — `IDEMPOTENCIA=off npm run report` y luego `npm run producer -- --duplicado`:
  el pedido se cuenta dos veces. Sin esa variable, una sola.
- **Replay** — `GROUP_ID=report-v2 FROM_BEGINNING=true npm run report` reconstruye los KPIs desde la
  historia. `FROM_BEGINNING` solo aplica a un grupo **sin offsets confirmados**: por eso `report` (que ya
  tiene offsets) no reconstruye nada y `report-v2` (nuevo) sí. `report-v2` no tiene DLT propia: si falla un
  mensaje, lo descarta con un aviso.

## Variables de entorno

| Variable | Por defecto | Efecto |
|---|---|---|
| `KAFKA_BROKERS` | `localhost:9092` | Brokers; clúster: `localhost:9092,localhost:9093,localhost:9094` |
| `REPLICATION_FACTOR` | `1` | Réplicas al crear tópicos (`3` en el clúster) |
| `MIN_INSYNC_REPLICAS` | `2` si RF ≥ 3 | `min.insync.replicas` de los tópicos |
| `GROUP_ID` | `report` / `audit` | Permite levantar otra copia (`report-v2`) |
| `FROM_BEGINNING` | `true` | `false` = solo mensajes nuevos (solo para grupos sin offsets) |
| `PROCESS_DELAY_MS` | `0` | Espera por mensaje (simula una consulta lenta a BD). También acepta `PROCESO_MS` |
| `IDEMPOTENCIA` | activa | `off` desactiva la protección contra duplicados en report |
| `VERBOSE` | `true` | `false` = sin línea por evento (para cargas grandes) |
| `LOG_CADA` | `500` | Avance cada N mensajes |
| `BACKOFF_MS` | `1000` | Espera base entre reintentos (1 s, 2 s, 4 s) |
| `KEY_POR` | `pedidoId` | `eventId` solo para el experimento de la key |

## Clúster de 3 brokers (caso de replicación)

```bash
npm run down                 # el clúster usa los mismos puertos que el broker único
npm run up:cluster
REPLICATION_FACTOR=3 npm run setup
KAFKA_BROKERS=localhost:9092,localhost:9093,localhost:9094 npm run report
docker stop p360-kafka-2     # cae un broker; con RF=3 y min.insync.replicas=2, acks=all sigue escribiendo
```

Consume mucha memoria: bájalo al terminar (`npm run down:cluster`).

## Pruebas automáticas

```bash
npm test
```

Cubren el contrato, las transiciones, los KPIs (incluida la idempotencia), el flujo de report y audit,
el generador de 5.000 eventos y la infraestructura del consumidor (reintentos y DLT) con un Kafka simulado.
**No** prueban Kafka real: eso se verifica levantando Docker.

## Notas

- Al arrancar audit, KafkaJS muestra `Limiting retries for the idempotent producer may invalidate EoS guarantees`.
  Es esperado: viene de `retry.retries` en `shared/kafka.js`.
- Report y audit guardan su estado **en memoria**; si se reinician lo pierden. Se recupera con un replay
  (grupo nuevo + `FROM_BEGINNING=true`) o, en el proyecto final, persistiéndolo en una base de datos.
- `retention.bytes` de Kafka es **por partición**: 512 MB × 3 particiones.

## Pendiente

Endpoints de solo lectura de report y audit (Parte 5), medición de lag con varias instancias
(`PORT`/lag, Parte 6), scripts `lag`, `replicas`, `retencion`, `carga` y `particiones`, y conectar el
servicio de pedidos real (reemplaza a `bridge/`).
