// Reglas puras del cobro de planes (sin red ni base de datos), para poder
// probarlas con `deno test`. index.ts hace las consultas y los mensajes.

export type SuscripcionActual = {
  nivel: string;
  estado: string;
  fecha_fin: string | null;
} | null;

/** Consultas con IA por dia de cada plan. null = sin limite por usuario. */
export const NIVEL_LIMITES_DIARIOS: Record<string, number | null> = {
  gratis: 5,
  basico: 30,
  consultoria: 100,
  empresarial: null,
};

/** Cupo diario de un plan. Un nivel desconocido usa el cupo gratis; null se
 * devuelve tal cual (con `??` el plan empresarial caia al cupo gratis). */
export function limiteDiarioPlan(nivel: string): number | null {
  return Object.hasOwn(NIVEL_LIMITES_DIARIOS, nivel)
    ? NIVEL_LIMITES_DIARIOS[nivel]
    : NIVEL_LIMITES_DIARIOS.gratis;
}

function sumarDias(isoDate: string, dias: number): string {
  const [year, month, day] = isoDate.split("-").map(Number);
  return new Date(Date.UTC(year, month - 1, day + dias)).toISOString().slice(0, 10);
}

/** true si la suscripcion esta activa y no ha vencido (el dia de fecha_fin cuenta). */
export function suscripcionVigente(actual: SuscripcionActual, hoy: string): boolean {
  return actual?.estado === "activo" && (!actual.fecha_fin || actual.fecha_fin >= hoy);
}

/** Fecha de fin al confirmar un pago. Renovar el MISMO plan antes de que venza
 * suma los dias a los que quedaban; un plan distinto, vencido o cancelado
 * empieza a contar desde hoy. */
export function calcularFechaFinPago(
  actual: SuscripcionActual,
  nivelPagado: string,
  hoy: string,
  dias: number,
): string {
  const renueva = suscripcionVigente(actual, hoy) && actual?.nivel === nivelPagado && actual.fecha_fin;
  return sumarDias(renueva ? actual!.fecha_fin! : hoy, dias);
}

/** Deja el codigo de operacion de Yape en solo digitos, para que "012-345 678"
 * y "012345678" cuenten como el mismo pago. Devuelve null si no parece un
 * codigo (por ejemplo, si copian literalmente "codigo_de_operacion"). */
export function normalizarCodigoOperacion(texto: string): string | null {
  const codigo = texto.replace(/[\s\-.#<>]/g, "");
  return /^\d{6,20}$/.test(codigo) ? codigo : null;
}

// digemid_pagos_yape.nivel guarda que se pago: el nombre de un plan, o
// "poes:<id>" para la revision de un documento.
const PREFIJO_POES = "poes:";

export function conceptoPoes(poesId: string): string {
  return `${PREFIJO_POES}${poesId}`;
}

export function poesIdDeConcepto(concepto: string): string | null {
  return concepto.startsWith(PREFIJO_POES) ? concepto.slice(PREFIJO_POES.length) : null;
}
