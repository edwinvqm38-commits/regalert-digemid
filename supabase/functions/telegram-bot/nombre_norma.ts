/** Nombres de normas y fechas como los lee una persona. */

const CLAVE = /\b(LEY|DS|DL|DU|RM|RD|RS|RVM|DEC)-(\d{1,5})(?:-(\d{4}))?((?:-[A-Z]{2,})*)\b/g;

/** "LEY-31013-2020" → "Ley 31013"; "DS-016-2011-SA" → "DS 016-2011-SA". */
export function nombrarNormas(texto: string): string {
  return texto.replace(CLAVE, (_todo, tipo, numero, anio, sector) => {
    if (tipo === "LEY") return `Ley ${numero}`;
    return `${tipo === "DEC" ? "Decisión" : tipo} ${numero}${anio && tipo !== "DEC" ? `-${anio}` : ""}${sector}`;
  });
}

export function nombreNorma(clave: string): string {
  return nombrarNormas(String(clave ?? ""));
}

/** 2009-11-26 → 26/11/2009, dentro de cualquier texto. */
export function formatearFecha(texto: string): string {
  return texto.replace(/\b(\d{4})-(\d{2})-(\d{2})\b/g, "$3/$2/$1");
}
