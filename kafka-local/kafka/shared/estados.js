// Regla del caso: "no se puede despachar sin aceptar".
// Solo se puede comprobar si los eventos de un pedido llegan EN ORDEN: Kafka garantiza
// orden dentro de una partición, y la key pedidoId manda todo el pedido a la misma.
const INICIO = 'INICIO';

const TRANSICIONES = {
  [INICIO]: ['PEDIDO_CREADO'],
  PEDIDO_CREADO: ['PEDIDO_ACEPTADO', 'PEDIDO_CANCELADO'],
  PEDIDO_ACEPTADO: ['PEDIDO_EN_PREPARACION', 'PEDIDO_CANCELADO'],
  PEDIDO_EN_PREPARACION: ['PEDIDO_DESPACHADO', 'PEDIDO_CANCELADO'],
  PEDIDO_DESPACHADO: ['PEDIDO_ENTREGADO'],
  PEDIDO_ENTREGADO: [],   // estado final
  PEDIDO_CANCELADO: [],   // estado final
};

const FINALES = ['PEDIDO_ENTREGADO', 'PEDIDO_CANCELADO'];

// anterior = tipo del último evento del pedido (null/undefined si es el primero)
function transicionValida(anterior, nuevo) {
  const clave = anterior ?? INICIO;
  if (!Object.hasOwn(TRANSICIONES, clave)) return false;
  return TRANSICIONES[clave].includes(nuevo);
}

module.exports = { TRANSICIONES, FINALES, transicionValida };
