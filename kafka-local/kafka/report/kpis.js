// KPIs del panel /reports: negocio PURO (sin Kafka ni HTTP).
//   aplicar(evento) -> actualiza los KPIs        (lo llama el consumidor)
//   obtener()       -> devuelve los KPIs listos   (lo llamarán los endpoints)
//
// IDEMPOTENCIA=off desactiva la protección contra duplicados (solo para el experimento
// de la Parte 3: ver el doble conteo antes de proteger).
const { estadoDe } = require('../shared/dto');
const { FINALES } = require('../shared/estados');

function crearKpis({ idempotencia = true } = {}) {
  const ventasPorHora = new Map();   // '2026-10-27T16' -> total vendido
  const pedidos = new Map();         // pedidoId -> { tipo, creadoEn, total, horaVenta, entregadoEn, ultimoEventId }
  const unidades = new Map();        // productoId -> unidades vendidas
  const vistos = new Set();          // eventId ya aplicados (idempotencia, at-least-once)
  let duplicados = 0;

  const tipoActual = (pedidoId) => pedidos.get(pedidoId)?.tipo ?? null;
  const ultimoEventId = (pedidoId) => pedidos.get(pedidoId)?.ultimoEventId ?? null;
  const yaProcesado = (eventId) => idempotencia && vistos.has(eventId);
  const registrarDuplicado = () => { duplicados++; };

  function aplicar(e) {
    if (idempotencia) {
      if (vistos.has(e.eventId)) { duplicados++; return false; }
      vistos.add(e.eventId);
    }

    const p = pedidos.get(e.pedidoId) ?? {};
    p.tipo = e.tipo;
    p.ultimoEventId = e.eventId;

    if (e.tipo === 'PEDIDO_CREADO') {
      const hora = e.fecha.slice(0, 13);                       // YYYY-MM-DDTHH
      ventasPorHora.set(hora, (ventasPorHora.get(hora) || 0) + e.total);
      p.creadoEn = e.fecha;
      p.total = e.total;
      p.horaVenta = hora;
      for (const it of e.items || []) {
        unidades.set(it.productoId, (unidades.get(it.productoId) || 0) + it.cantidad);
      }
    }

    if (e.tipo === 'PEDIDO_CANCELADO' && p.horaVenta !== undefined) {
      // un pedido cancelado se resta de la hora en que se vendió
      ventasPorHora.set(p.horaVenta, ventasPorHora.get(p.horaVenta) - p.total);
    }

    if (e.tipo === 'PEDIDO_ENTREGADO') p.entregadoEn = e.fecha;

    pedidos.set(e.pedidoId, p);
    return true;
  }

  function obtener() {
    const horas = [...ventasPorHora.entries()]
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([hora, total]) => ({ hora, total }));

    const entregados = [];
    const porEstado = new Map();
    for (const [pedidoId, p] of pedidos) {
      if (p.entregadoEn && p.creadoEn) {
        entregados.push({
          pedidoId,
          segundos: Math.round((Date.parse(p.entregadoEn) - Date.parse(p.creadoEn)) / 1000),
        });
      }
      if (!FINALES.includes(p.tipo)) {       // solo pedidos activos
        const estado = estadoDe(p.tipo);
        porEstado.set(estado, (porEstado.get(estado) || 0) + 1);
      }
    }

    const promedioSeg = entregados.length
      ? Math.round(entregados.reduce((s, x) => s + x.segundos, 0) / entregados.length)
      : 0;

    const topProductos = [...unidades.entries()]
      .sort(([ia, ua], [ib, ub]) => ub - ua || ia.localeCompare(ib))
      .slice(0, 3)
      .map(([productoId, u]) => ({ productoId, unidades: u }));

    return {
      ventasPorHora: horas,                                       // [{ hora, total }]
      leadTimePromedioSeg: promedioSeg,
      leadTime: { promedioSeg, pedidos: entregados },             // [{ pedidoId, segundos }]
      pedidosPorEstado: [...porEstado.entries()].map(([estado, cantidad]) => ({ estado, cantidad })),
      topProductos,                                               // 3 primeros: [{ productoId, unidades }]
      duplicadosIgnorados: duplicados,
      pedidosTotales: pedidos.size,
    };
  }

  return { aplicar, obtener, tipoActual, ultimoEventId, yaProcesado, registrarDuplicado };
}

// Instancia que usa el servicio report
const instancia = crearKpis({ idempotencia: process.env.IDEMPOTENCIA !== 'off' });

module.exports = { crearKpis, ...instancia };
