// Traduce { topic, particiones, retencionDias, ... } al formato de admin.createTopics.
//   REPLICATION_FACTOR=3   -> para el clúster de 3 brokers (por defecto 1: un solo broker)
//   MIN_INSYNC_REPLICAS=2  -> por defecto 2 si RF >= 3 (con acks=all tolera caer 1 broker)
function definicionTopico({
  topic,
  particiones,
  retencionDias,
  retencionMs,            // alternativa a retencionDias (útil para demos de retención cortas)
  segmentMs,              // rotación de segmentos: sin esto, retention.ms corto no borra nada
  retencionBytes,
  cleanupPolicy = 'delete',
  configExtra = {},
}) {
  const replicationFactor = Number(process.env.REPLICATION_FACTOR || 1);
  const minIsr = Number(process.env.MIN_INSYNC_REPLICAS || (replicationFactor >= 3 ? 2 : 1));

  const entradas = {
    'cleanup.policy': cleanupPolicy,
    'retention.ms': String(Math.round(retencionMs ?? retencionDias * 86400000)),
    ...(segmentMs !== undefined ? { 'segment.ms': String(Math.round(segmentMs)) } : {}),
    ...(retencionBytes ? { 'retention.bytes': String(retencionBytes) } : {}),
    ...(replicationFactor > 1 ? { 'min.insync.replicas': String(minIsr) } : {}),
    ...Object.fromEntries(Object.entries(configExtra).map(([k, v]) => [k, String(v)])),
  };

  return {
    topic,
    numPartitions: particiones,
    replicationFactor,
    configEntries: Object.entries(entradas).map(([name, value]) => ({ name, value })),
  };
}

module.exports = { definicionTopico };
