export interface AvancePoes {
  lev: string[];
  conf: string[];
  na: string[];
}

const CODIGO_VALIDO = /^[ANER]-\d{2,3}$/;
const MAX_CODIGOS = 300;

/**
 * Convierte "L:A-01,A-02 C:A-03 N:E-01" (lo que genera el boton «Copiar
 * avance» del informe) en listas de codigos de checklist: L = levantadas,
 * C = por confirmar, N = no aplica. "-" significa lista vacia.
 *
 * Devuelve null si algun codigo no tiene la forma A-01 / N-02 / E-03 / R-01,
 * si hay mas de 300 codigos o si el texto no trae ningun grupo L:/C:/N:.
 */
export function parsearAvancePoes(texto: string): AvancePoes | null {
  const resultado: AvancePoes = { lev: [], conf: [], na: [] };
  const claves: Record<string, keyof AvancePoes> = { L: "lev", C: "conf", N: "na" };
  let grupos = 0;
  let total = 0;
  for (const parte of texto.trim().split(/\s+/)) {
    const m = parte.match(/^([LCN]):(.*)$/i);
    if (!m) continue;
    grupos++;
    const lista = resultado[claves[m[1].toUpperCase()]];
    for (const codigo of m[2].split(",")) {
      const limpio = codigo.trim().toUpperCase();
      if (limpio === "" || limpio === "-") continue;
      if (!CODIGO_VALIDO.test(limpio)) return null;
      lista.push(limpio);
      if (++total > MAX_CODIGOS) return null;
    }
  }
  return grupos > 0 ? resultado : null;
}
