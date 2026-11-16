// Contrato del evento v2 de Pedidos360 (lo que publica orders y leen report/audit).
//
//   {
//     "eventId": "8ae4d8b2-...", "tipo": "PEDIDO_CREADO", "version": 2,
//     "fecha": "2026-11-11T15:12:54.361Z",
//     "pedidoId": "PED-MKOR-000003", "clienteId": "CLI-0397", "total": 19470,
//     "actor": { "usuarioId": "CLI-0397", "rol": "CLIENTE" },
//     "estadoAnterior": null, "estadoNuevo": "CREADO",
//     "items": [{ "productoId": "PRD-002", "nombre": "...", "categoria": "ARMAS",
//                 "cantidad": 1, "precioUnitario": 4200 }],
//     "canal": "APP", "comuna": "Providencia", "sucursalId": "SUC-01"
//   }
const crypto = require('crypto');

const VERSION = 2;

const TIPOS = [
  'PEDIDO_CREADO',
  'PEDIDO_ACEPTADO',
  'PEDIDO_EN_PREPARACION',
  'PEDIDO_DESPACHADO',
  'PEDIDO_ENTREGADO',
  'PEDIDO_CANCELADO',
];
const ROLES = ['CLIENTE', 'OPERADOR', 'ADMIN'];

// 'PEDIDO_EN_PREPARACION' -> 'EN_PREPARACION'
const estadoDe = (tipo) => String(tipo).replace(/^PEDIDO_/, '');
const ESTADOS = TIPOS.map(estadoDe);

function crearEvento(d) {
  return {
    eventId: d.eventId || crypto.randomUUID(),
    tipo: d.tipo,
    version: VERSION,
    fecha: d.fecha || new Date().toISOString(),
    pedidoId: d.pedidoId,
    clienteId: d.clienteId,
    total: d.total,
    actor: d.actor,
    estadoAnterior: d.estadoAnterior ?? null,
    estadoNuevo: d.estadoNuevo ?? (d.tipo ? estadoDe(d.tipo) : undefined),
    items: d.items,
    canal: d.canal,
    comuna: d.comuna,
    sucursalId: d.sucursalId,
  };
}

const esTexto = (v) => typeof v === 'string' && v.trim() !== '';
const esFecha = (v) => typeof v === 'string' && !Number.isNaN(Date.parse(v));

// Devuelve la lista de errores de contrato ([] = evento válido).
// Valida la FORMA del evento; las reglas de negocio (transiciones) las aplica cada servicio.
function validar(e) {
  if (!e || typeof e !== 'object' || Array.isArray(e)) return ['el evento no es un objeto'];
  const err = [];

  if (!esTexto(e.eventId)) err.push('eventId requerido');
  if (!TIPOS.includes(e.tipo)) err.push('tipo invalido');
  if (e.version !== VERSION) err.push(`version debe ser ${VERSION}`);
  if (!esFecha(e.fecha)) err.push('fecha invalida');
  if (!esTexto(e.pedidoId)) err.push('pedidoId requerido');
  if (!esTexto(e.clienteId)) err.push('clienteId requerido');
  if (typeof e.total !== 'number' || !Number.isFinite(e.total) || e.total < 0) err.push('total');
  if (!esTexto(e.canal)) err.push('canal requerido');

  // Quién hizo el cambio
  if (!e.actor || typeof e.actor !== 'object' || !esTexto(e.actor.usuarioId) || !ROLES.includes(e.actor.rol)) {
    err.push(`actor invalido (usuarioId y rol: ${ROLES.join('|')})`);
  }

  // Estados: coherentes con el tipo
  if (TIPOS.includes(e.tipo)) {
    if (e.estadoNuevo !== estadoDe(e.tipo)) err.push('estadoNuevo no coincide con tipo');
    const anteriorOk = e.tipo === 'PEDIDO_CREADO'
      ? e.estadoAnterior == null
      : ESTADOS.includes(e.estadoAnterior);
    if (!anteriorOk) err.push('estadoAnterior invalido');
  }

  // Items: obligatorios en PEDIDO_CREADO; si vienen, deben ser válidos y cuadrar con el total
  if (e.tipo === 'PEDIDO_CREADO' && (!Array.isArray(e.items) || e.items.length === 0)) {
    err.push('items requerido en PEDIDO_CREADO');
  }
  if (e.items !== undefined) {
    if (!Array.isArray(e.items)) {
      err.push('items debe ser un arreglo');
    } else if (e.items.length > 0) {
      let itemsOk = true;
      e.items.forEach((it, i) => {
        if (!esTexto(it?.productoId)) { err.push(`items[${i}].productoId requerido`); itemsOk = false; }
        if (!Number.isInteger(it?.cantidad) || it.cantidad <= 0) { err.push(`items[${i}].cantidad debe ser > 0`); itemsOk = false; }
        if (typeof it?.precioUnitario !== 'number' || !(it.precioUnitario >= 0)) { err.push(`items[${i}].precioUnitario invalido`); itemsOk = false; }
      });
      if (itemsOk && typeof e.total === 'number') {
        const suma = e.items.reduce((s, it) => s + it.cantidad * it.precioUnitario, 0);
        if (Math.abs(suma - e.total) > 0.01) err.push(`total (${e.total}) no cuadra con items (${suma})`);
      }
    }
  }

  return err;
}

module.exports = { VERSION, TIPOS, ESTADOS, ROLES, estadoDe, crearEvento, validar };
