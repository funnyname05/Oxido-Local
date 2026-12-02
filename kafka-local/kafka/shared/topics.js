// Topología de tópicos de Pedidos360 (cada número tiene una razón).
// Todo tópico nuevo se agrega AQUÍ y se crea con `npm run setup` (nunca a mano en Kafka UI).
const PEDIDOS = 'pedidos.eventos';
const AUDIT_TIMELINE = 'audit.timeline';

// Una DLT por consumidor: así se sabe QUIÉN falló. Nombre: pedidos.eventos.<grupo>.dlt
const dltDe = (groupId) => `${PEDIDOS}.${groupId}.dlt`;
const DLT_REPORT = dltDe('report');
const DLT_AUDIT = dltDe('audit');
// Grupo real del backend local (report + audit + notificaciones + simulaciones).
const DLT_LOCAL = dltDe('local-backend');

const MB = 1024 * 1024;

const TOPICOS = [
  // 3 carriles para escalar; la key (pedidoId) mantiene el orden de cada pedido.
  // retention.bytes se aplica POR PARTICIÓN (512 MB x 3 = hasta 1,5 GB en total).
  { topic: PEDIDOS, particiones: 3, retencionDias: 7, retencionBytes: 512 * MB },
  // Poco volumen; se conservan 30 días para investigar los fallos.
  { topic: DLT_REPORT, particiones: 3, retencionDias: 30 },
  { topic: DLT_AUDIT, particiones: 3, retencionDias: 30 },
  { topic: DLT_LOCAL, particiones: 3, retencionDias: 30 },
  // Historial legible por pedido. compact,delete: conserva el último valor de cada key
  // y además borra por tiempo.
  { topic: AUDIT_TIMELINE, particiones: 3, retencionDias: 30, cleanupPolicy: 'compact,delete' },
];

module.exports = { PEDIDOS, AUDIT_TIMELINE, DLT_REPORT, DLT_AUDIT, DLT_LOCAL, dltDe, TOPICOS };
