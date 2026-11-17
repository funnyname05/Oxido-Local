// Parser mínimo de flags --clave=valor para los scripts de demostración.
//   --grupo=report  ->  { grupo: 'report' }
//   --watch         ->  { watch: true }
function opciones(argv) {
  const o = {};
  for (const a of argv) {
    const m = /^--([^=]+)(?:=(.*))?$/.exec(a);
    if (m) o[m[1]] = m[2] ?? true;
  }
  return o;
}

const numero = (valor, porDefecto, nombre) => {
  if (valor === undefined) return porDefecto;
  const n = Number(valor);
  if (!Number.isFinite(n) || n < 0) throw new Error(`--${nombre} debe ser un número >= 0`);
  return n;
};

const dormir = (ms) => new Promise((r) => setTimeout(r, ms));

const segundos = (ms) => `${(ms / 1000).toFixed(2)} s`;

module.exports = { opciones, numero, dormir, segundos };
